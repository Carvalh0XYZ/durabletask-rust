//! Pure task retry decisions from durabletask-go/task/activity.go and orchestrator.go.

use crate::{failure_details::InvalidArgument, wire::TaskFailureDetails};
use prost_types::Timestamp;
use std::{fmt, sync::Arc, time::Duration};

/// The outcome of the last attempt.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum RetryOutcome<'a> {
    /// The caller canceled the task.
    Canceled,
    /// The error carried no durable failure details.
    MissingDetails,
    /// The task or entity supplied durable failure details.
    Failed(&'a TaskFailureDetails),
}

/// History inputs available to the retry predicate.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct RetryContext<'a> {
    /// One-based number of the failed attempt.
    pub last_attempt_number: u64,
    /// Failure reported for that attempt.
    pub last_failure: &'a TaskFailureDetails,
    /// Time since the first attempt, clamped to the Go duration range.
    pub total_retry_time: Duration,
}

/// A deterministic predicate that may veto retries using the supplied history.
pub type RetryHandler = Arc<dyn Fn(RetryContext<'_>) -> bool + Send + Sync>;

/// Caller-owned task retry settings, expressed in signed nanoseconds like Go.
#[derive(Clone, Default)]
pub struct RetryPolicy {
    /// Total attempts including the first. Nonpositive values select one attempt.
    pub max_attempts: i64,
    /// Required positive interval before the first retry.
    pub initial_retry_interval_ns: i64,
    /// Multiplier for each subsequent delay. Nonpositive values select one.
    pub backoff_coefficient: f64,
    /// Maximum single delay. Nonpositive values select the largest Go duration.
    pub max_retry_interval_ns: i64,
    /// Total retry window. Nonpositive values and [`i64::MAX`] disable the deadline.
    pub retry_timeout_ns: i64,
    /// Optional predicate applied after cancellation, retryability and expiry checks.
    pub handle: Option<RetryHandler>,
}

impl fmt::Debug for RetryPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryPolicy")
            .field("max_attempts", &self.max_attempts)
            .field("initial_retry_interval_ns", &self.initial_retry_interval_ns)
            .field("backoff_coefficient", &self.backoff_coefficient)
            .field("max_retry_interval_ns", &self.max_retry_interval_ns)
            .field("retry_timeout_ns", &self.retry_timeout_ns)
            .field("has_handler", &self.handle.is_some())
            .finish()
    }
}

/// An independent, validated snapshot of [`RetryPolicy`].
#[derive(Clone, Debug)]
pub struct NormalizedRetryPolicy(RetryPolicy, bool);

impl RetryPolicy {
    /// Validate the policy without changing the caller's settings.
    ///
    /// # Errors
    /// Returns [`InvalidArgument`] if the initial interval is not positive.
    pub fn validate(&self) -> Result<(), InvalidArgument> {
        if self.initial_retry_interval_ns <= 0 {
            return Err(anyhow::Error::msg("InitialRetryInterval must be greater than 0").into());
        }
        Ok(())
    }

    /// Copy the policy and apply Go defaults to the copy.
    ///
    /// # Errors
    /// Returns [`InvalidArgument`] if [`Self::validate`] rejects the initial interval.
    pub fn normalized(&self) -> Result<NormalizedRetryPolicy, InvalidArgument> {
        self.validate()?;
        let mut policy = self.clone();
        let timed = policy.retry_timeout_ns > 0 || policy.handle.is_some();
        policy.max_attempts = policy.max_attempts.max(1);
        if policy.backoff_coefficient <= 0.0 {
            policy.backoff_coefficient = 1.0;
        }
        if policy.max_retry_interval_ns <= 0 {
            policy.max_retry_interval_ns = i64::MAX;
        }
        if policy.retry_timeout_ns <= 0 {
            policy.retry_timeout_ns = i64::MAX;
        }
        policy.handle.get_or_insert_with(|| Arc::new(|_| true));
        Ok(NormalizedRetryPolicy(policy, timed))
    }
}

impl NormalizedRetryPolicy {
    /// Borrow the settings with their defaults applied.
    #[must_use]
    pub fn as_policy(&self) -> &RetryPolicy {
        &self.0
    }

    // A limit or a caller's handler reads the time since the first attempt.
    pub(crate) fn reads_elapsed_time(&self) -> bool {
        self.1
    }

    /// Compute the delay for a zero-based attempt, returning zero to stop.
    ///
    /// The scheduling loop checks the attempt limit separately. Both timestamps
    /// come from history. A delay may end exactly at the deadline.
    ///
    /// # Examples
    ///
    /// ```
    /// use durabletask::retry_policy::{RetryOutcome, RetryPolicy};
    /// use durabletask::wire::TaskFailureDetails;
    /// use prost_types::Timestamp;
    /// use std::time::Duration;
    ///
    /// let policy = RetryPolicy {
    ///     max_attempts: 3,
    ///     initial_retry_interval_ns: 500_000,
    ///     ..Default::default()
    /// }.normalized()?;
    /// let now = Timestamp::default();
    /// let failure = TaskFailureDetails::default();
    /// let delay = policy.next_delay(now, 0, now, RetryOutcome::Failed(&failure));
    /// assert_eq!(delay, Duration::from_micros(500));
    /// # Ok::<(), durabletask::failure_details::InvalidArgument>(())
    /// ```
    #[must_use]
    pub fn next_delay(
        &self,
        now: Timestamp,
        attempt: u32,
        first_attempt: Timestamp,
        outcome: RetryOutcome<'_>,
    ) -> Duration {
        let RetryOutcome::Failed(failure) = outcome else {
            return Duration::ZERO;
        };
        if failure.is_non_retriable {
            return Duration::ZERO;
        }

        // Widen before subtraction so even the extreme protobuf dates fit.
        let elapsed = (i128::from(now.seconds) - i128::from(first_attempt.seconds)) * 1_000_000_000
            + i128::from(now.nanos)
            - i128::from(first_attempt.nanos);
        let policy = &self.0;
        let remaining = if policy.retry_timeout_ns == i64::MAX {
            i128::from(i64::MAX)
        } else {
            i128::from(policy.retry_timeout_ns) - elapsed
        };
        if remaining <= 0 {
            return Duration::ZERO;
        }
        let context = RetryContext {
            last_attempt_number: u64::from(attempt) + 1,
            last_failure: failure,
            total_retry_time: Duration::from_nanos(elapsed.clamp(0, i128::from(i64::MAX)) as u64),
        };
        if let Some(handle) = &policy.handle
            && !handle(context)
        {
            return Duration::ZERO;
        }

        let delay = self.backoff_ns(attempt);
        if i128::from(delay) > remaining {
            return Duration::ZERO;
        }
        Duration::from_nanos(delay)
    }

    fn backoff_ns(&self, attempt: u32) -> u64 {
        let initial = self.0.initial_retry_interval_ns.unsigned_abs();
        let cap = self.0.max_retry_interval_ns.unsigned_abs();
        let coefficient = self.0.backoff_coefficient;
        // A unit multiplier must preserve every integer nanosecond above 2^53.
        if attempt == 0 || coefficient == 1.0 {
            return initial.min(cap);
        }
        let scaled = initial as f64 * coefficient.powf(f64::from(attempt));
        if scaled < cap as f64 {
            // Go truncates fractional nanoseconds. Reserve zero for stopping.
            (scaled as u64).max(1)
        } else {
            cap
        }
    }
}

/// Type of work scheduled by a retrying call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryTarget {
    /// Invoke a registered activity.
    Activity,
    /// Start a child with an ID derived from the parent and action ID.
    SubOrchestration,
}

/// Task kind and immutable settings captured before scheduling.
#[derive(Clone, Debug)]
pub struct RetryOptions {
    pub(crate) target: RetryTarget,
    pub(crate) policy: NormalizedRetryPolicy,
}
impl RetryOptions {
    /// Capture settings for an activity.
    ///
    /// # Errors
    /// Returns [`InvalidArgument`] for a nonpositive initial interval.
    pub fn activity(settings: &RetryPolicy) -> Result<Self, InvalidArgument> {
        Ok(Self {
            target: RetryTarget::Activity,
            policy: settings.normalized()?,
        })
    }
    /// Capture settings for a child orchestration.
    ///
    /// # Errors
    /// Returns [`InvalidArgument`] for a nonpositive initial interval.
    pub fn sub_orchestration(settings: &RetryPolicy) -> Result<Self, InvalidArgument> {
        Ok(Self {
            target: RetryTarget::SubOrchestration,
            policy: settings.normalized()?,
        })
    }
    /// Inspect the private snapshot including its defaults.
    #[must_use]
    pub fn policy(&self) -> &RetryPolicy {
        self.policy.as_policy()
    }
}

/// A retry decision caused by a newly delivered failure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryMetric {
    /// Parent instance being replayed.
    pub instance_id: String,
    /// Name of the scheduled activity or child.
    pub task_name: String,
    /// Kind of work to repeat.
    pub target: RetryTarget,
    /// One-based attempt that failed.
    pub failed_attempt: u64,
    /// One-based attempt scheduled after the delay.
    pub next_attempt: u64,
    /// Delay from the failure turn's replay clock.
    pub delay: Duration,
}
