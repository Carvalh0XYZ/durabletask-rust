//! Sequential Python activity and sub-orchestration calls.
//! Retry schedules reuse the task ID. Only timers consume additional IDs.
pub mod executor_turns;
use super::{Chain, Context, add_ns, matches_schedule};
use crate::{
    rollover::RolloverProtocol,
    wire::{
        CreateTimerAction, OrchestratorAction, TaskFailureDetails,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use prost_types::Timestamp;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// Python retry settings. A zero interval schedules an immediate durable timer.
/// An absent cap or timeout leaves that limit disabled.
#[derive(Clone, Debug)]
pub struct PythonRetryPolicy {
    pub first_interval: Duration,
    pub max_attempts: u32,
    pub backoff_coefficient: f64,
    pub max_interval: Option<Duration>,
    pub timeout: Option<Duration>,
}

impl Default for PythonRetryPolicy {
    fn default() -> Self {
        Self {
            first_interval: Duration::ZERO,
            max_attempts: 1,
            backoff_coefficient: 1.0,
            max_interval: None,
            timeout: None,
        }
    }
}

impl PythonRetryPolicy {
    // Use the durable orchestration clock at failure and again when the
    // timer fires. A delayed delivery can cross the exclusive deadline.
    fn expired(&self, first: Timestamp, now: Timestamp) -> bool {
        let elapsed = (i128::from(now.seconds) - i128::from(first.seconds)) * 1_000_000_000
            + i128::from(now.nanos)
            - i128::from(first.nanos);
        self.timeout
            .is_some_and(|limit| elapsed >= limit.as_nanos() as i128)
    }

    fn can_retry(&self, attempt: u32, failure: &TaskFailureDetails) -> bool {
        !failure.is_non_retriable && attempt + 1 < self.max_attempts
    }

    fn delay(&self, attempt: u32, first: Timestamp, now: Timestamp) -> Result<Option<Duration>> {
        if self.expired(first, now) {
            return Ok(None);
        }
        let mut seconds = if self.first_interval.is_zero() {
            0.0
        } else {
            self.first_interval.as_secs_f64() * self.backoff_coefficient.powf(f64::from(attempt))
        };
        if let Some(cap) = self.max_interval {
            seconds = seconds.min(cap.as_secs_f64());
        }
        // Python timedelta rounds fractional microseconds to the nearest even value.
        let micros = (seconds * 1_000_000.0).round_ties_even();
        ensure!(
            micros.is_finite() && micros <= (i64::MAX / 1000) as f64,
            "retry delay out of range"
        );
        Ok(Some(Duration::from_micros(micros as u64)))
    }
}

impl Context<'_> {
    /// Replay an activity or child under the Python protocol. Supply a
    /// ScheduleTask or CreateSubOrchestration action including its encoded input.
    /// A missing timer limit disables chunking. A named stop event can win
    /// during a retry delay, returning None so the workflow can finish or roll over.
    ///
    /// # Errors
    /// Propagate suspension and inconsistent history with `?`. Invalid settings,
    /// timestamps and result types fail the turn. Use [Self::python_task_failure]
    /// to distinguish exhausted or permanent task failures from suspension.
    pub fn python_call<T: DeserializeOwned>(
        &mut self,
        action: Action,
        retry: Option<&PythonRetryPolicy>,
        maximum_timer_interval: Option<Duration>,
        stop_event: Option<&str>,
    ) -> Result<Option<T>> {
        ensure!(
            self.protocol == RolloverProtocol::Python,
            "Python replay required"
        );
        ensure!(stop_event != Some(""), "empty stop event");
        let limit = maximum_timer_interval
            .map(|d| i64::try_from(d.as_nanos()))
            .transpose()?
            .unwrap_or(i64::MAX);
        ensure!(limit > 0, "empty timer interval");
        let activity = match &action {
            Action::ScheduleTask(task) => {
                ensure!(
                    !task.name.is_empty() && self.activities.contains(&task.name.as_str()),
                    "unregistered activity"
                );
                true
            }
            Action::CreateSubOrchestration(child) => {
                ensure!(
                    !child.name.is_empty() && !child.instance_id.is_empty(),
                    "missing child name or instance"
                );
                false
            }
            _ => bail!("expected activity or child"),
        };
        if let Some(policy) = retry {
            ensure!(
                policy.max_attempts > 0
                    && policy.backoff_coefficient.is_finite()
                    && policy.backoff_coefficient >= 1.0,
                "invalid Python retry policy"
            );
        }
        let first = self.clock;
        let id = self.next_id;
        self.begin_action(action.clone())?;
        let mut attempt = 0u32;
        loop {
            let Some((recorded, event)) = self.event()? else {
                self.waiting = true;
                bail!("waiting for task")
            };
            let outcome = match (activity, event) {
                (true, Event::TaskCompleted(e)) if e.task_scheduled_id == id => Ok(e.result),
                (false, Event::SubOrchestrationInstanceCompleted(e))
                    if e.task_scheduled_id == id =>
                {
                    Ok(e.result)
                }
                (true, Event::TaskFailed(e)) if e.task_scheduled_id == id => Err(e.failure_details),
                (false, Event::SubOrchestrationInstanceFailed(e)) if e.task_scheduled_id == id => {
                    Err(e.failure_details)
                }
                (_, event)
                    if attempt > 0
                        && recorded == id
                        && matches_schedule(&action, &event)
                        && self.acknowledge_python(id) =>
                {
                    continue;
                }
                (_, event) => {
                    let message = format!("unexpected task result for {id}");
                    return self.changed(recorded, &event, message);
                }
            };
            let failure = match outcome {
                Ok(raw) => {
                    return Ok(Some(serde_json::from_str(super::json_payload(
                        raw.as_deref(),
                    ))?));
                }
                Err(details) => self.required(details, "missing task failure")?,
            };
            if let Some(policy) = retry
                && policy.can_retry(attempt, &failure)
                && let now = self.usable_clock()?
                && let first = self.first_attempt(first, policy.timeout.is_some(), now)?
                && let Some(delay) = policy.delay(attempt, first, now)?
            {
                let ns = i64::try_from(delay.as_nanos())?;
                if !self.python_delay(now, ns, limit, stop_event)? {
                    return Ok(None);
                }
                let expired = policy.timeout.is_some()
                    && (policy.expired(first, self.step_clock()?)
                        || policy.expired(first, add_ns(now, ns)?));
                if !expired || self.committed_retry(id, &action) {
                    self.queue_python(id, action.clone());
                    attempt = attempt.checked_add(1).context("retry count overflow")?;
                    continue;
                }
            }
            return Err(crate::entity_dispatch::OperationFailure(task_failure(
                activity, id, failure,
            ))
            .into());
        }
    }

    /// Borrow the original Python task cause for a compensation handler.
    #[must_use]
    pub fn python_task_failure(error: &anyhow::Error) -> Option<&TaskFailureDetails> {
        let wrapper = &error
            .downcast_ref::<crate::entity_dispatch::OperationFailure>()?
            .0;
        if wrapper.error_type != "durabletask.task.TaskFailedError" {
            return None;
        }
        wrapper.inner_failure.as_deref()
    }

    // Python fixes the ID and position of an action when workflow code requests
    // it. Reserve both before a late task result can schedule its own retry.
    pub(super) fn reserve_python(&mut self, action: &Action) -> Result<Option<i32>> {
        if self.protocol != RolloverProtocol::Python {
            return Ok(None);
        }
        let id = self.next_id;
        self.next_id = id.checked_add(1).context("action ID overflow")?;
        self.queue_python(id, action.clone());
        Ok(Some(id))
    }

    // As in Python's ordered action dictionary, replacement keeps its position.
    pub(super) fn queue_python(&mut self, id: i32, action: Action) {
        if let Some(existing) = self.queued_actions.iter_mut().find(|a| a.id == id) {
            existing.orchestrator_action_type = Some(action);
        } else {
            self.queued_actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(action),
            });
        }
    }
    // A pre-upgrade worker may already have sent the retry. Only inspect
    // the history tail for an expired timer on replay. The normal event
    // loop still validates the acknowledgement and consumes its outcome.
    fn committed_retry(&self, id: i32, action: &Action) -> bool {
        if !self.is_replaying() {
            return false;
        }
        let matches = |event: &crate::wire::HistoryEvent| {
            event.event_id == id
                && event
                    .event_type
                    .as_ref()
                    .is_some_and(|kind| matches_schedule(action, kind))
        };
        self.lifecycle
            .resumed
            .iter()
            .any(|(event, _)| matches(event))
            || self.history.clone().any(|event| matches(&event))
    }
    pub(super) fn acknowledge_python(&mut self, id: i32) -> bool {
        let Some(index) = self.queued_actions.iter().position(|a| a.id == id) else {
            return false;
        };
        self.queued_actions.remove(index);
        true
    }
    fn python_delay(
        &mut self,
        start: Timestamp,
        delay: i64,
        limit: i64,
        stop: Option<&str>,
    ) -> Result<bool> {
        let mut chain = Chain::new(start, add_ns(start, delay)?, limit);
        loop {
            let id = self.next_id;
            self.next_id = id.checked_add(1).context("action ID overflow")?;
            self.queue_python(
                id,
                Action::CreateTimer(CreateTimerAction {
                    fire_at: Some(chain.at),
                }),
            );
            loop {
                let next = if let Some(name) = stop {
                    if let Some(index) = self
                        .buffered
                        .iter()
                        .position(|e| self.protocol.event_matches(&e.raised.name, name))
                    {
                        self.buffered.remove(index);
                        self.lifecycle.losing_timers.insert(id);
                        return Ok(false);
                    }
                    self.next_event(&[name])?
                } else {
                    self.event()?
                };
                match next {
                    Some((recorded, Event::TimerCreated(_)))
                        if recorded == id && self.acknowledge_python(id) => {}
                    Some((_, Event::TimerFired(timer))) if timer.timer_id == id => {
                        if self.chunk_fired(&mut chain, timer.fire_at)? {
                            return Ok(true);
                        }
                        break;
                    }
                    Some((_, Event::EventRaised(_))) => {
                        self.lifecycle.losing_timers.insert(id);
                        return Ok(false);
                    }
                    None => {
                        self.waiting = true;
                        bail!("waiting for retry timer")
                    }
                    Some((recorded, event)) => {
                        let message = format!("unexpected retry timer for {id}");
                        return self.changed(recorded, &event, message);
                    }
                }
            }
        }
    }
}

fn task_failure(activity: bool, id: i32, cause: TaskFailureDetails) -> TaskFailureDetails {
    let kind = if activity {
        "Activity"
    } else {
        "Sub-orchestration"
    };
    TaskFailureDetails {
        error_type: "durabletask.task.TaskFailedError".into(),
        error_message: format!("{kind} task #{id} failed: {}", cause.error_message),
        inner_failure: Some(Box::new(cause)),
        ..Default::default()
    }
}
