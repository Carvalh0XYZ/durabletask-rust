//! Transport policies from durabletask-python/grpc_options.py and internal/grpc_resiliency.py.
//! These decisions belong to a supervisor, outside deterministic orchestration replay.
use std::{
    fmt,
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    time::Duration,
};
use tonic::Code;

/// An invalid transport policy parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyError(&'static str);
impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for PolicyError {}

fn duration(seconds: f64, message: &'static str) -> Result<Duration, PolicyError> {
    Duration::try_from_secs_f64(seconds).map_err(|_| PolicyError(message))
}
fn positive(seconds: f64, message: &'static str) -> Result<Duration, PolicyError> {
    let value = duration(seconds, message)?;
    if value.is_zero() {
        return Err(PolicyError(message));
    }
    Ok(value)
}
fn threshold(value: i32) -> Result<u32, PolicyError> {
    value
        .try_into()
        .map_err(|_| PolicyError("channel_recreate_failure_threshold must be >= 0"))
}

/// Limits for a supervisor that replaces failed client channels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientPolicy {
    threshold: u32,
    min_interval: Duration,
}
impl Default for ClientPolicy {
    fn default() -> Self {
        Self {
            threshold: 5,
            min_interval: Duration::from_secs(30),
        }
    }
}
impl ClientPolicy {
    /// Parse the Python SDK's signed threshold and interval in seconds.
    ///
    /// # Errors
    /// Returns [`PolicyError`] for negative or unrepresentable values.
    pub fn new(failures: i32, interval: f64) -> Result<Self, PolicyError> {
        Ok(Self {
            threshold: threshold(failures)?,
            min_interval: duration(interval, "min_recreate_interval_seconds must be >= 0")?,
        })
    }
    /// Consecutive failures required to request a new channel. Zero disables it.
    pub fn threshold(self) -> u32 {
        self.threshold
    }
    /// Minimum time between channel replacements.
    pub fn min_recreate_interval(self) -> Duration {
        self.min_interval
    }
}

/// Worker timeouts and reconnect parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerPolicy {
    hello: Duration,
    idle: Option<Duration>,
    threshold: u32,
    base: Duration,
    cap: Duration,
}
impl Default for WorkerPolicy {
    fn default() -> Self {
        Self {
            hello: Duration::from_secs(30),
            idle: Some(Duration::from_secs(120)),
            threshold: 5,
            base: Duration::from_secs(1),
            cap: Duration::from_secs(30),
        }
    }
}
impl WorkerPolicy {
    /// Parse handshake, silence and backoff limits in seconds.
    ///
    /// # Errors
    /// Returns [`PolicyError`] for invalid durations, a negative threshold,
    /// a zero handshake or backoff, or a cap below the base.
    pub fn new(
        hello: f64,
        idle: f64,
        failures: i32,
        base: f64,
        cap: f64,
    ) -> Result<Self, PolicyError> {
        let hello = positive(hello, "hello_timeout_seconds must be > 0")?;
        let idle = duration(idle, "silent_disconnect_timeout_seconds must be >= 0")?;
        let threshold = threshold(failures)?;
        let base = positive(base, "reconnect_backoff_base_seconds must be > 0")?;
        let cap = positive(cap, "reconnect_backoff_cap_seconds must be > 0")?;
        if cap < base {
            return Err(PolicyError(
                "reconnect_backoff_cap_seconds must be >= reconnect_backoff_base_seconds",
            ));
        }
        Ok(Self {
            hello,
            idle: (!idle.is_zero()).then_some(idle),
            threshold,
            base,
            cap,
        })
    }
    /// Deadline for the Hello RPC.
    pub fn hello_timeout(self) -> Duration {
        self.hello
    }
    /// Maximum silence between work stream messages, if enabled.
    pub fn idle_timeout(self) -> Option<Duration> {
        self.idle
    }
    /// Number of successive transport failures before replacing a channel.
    pub fn threshold(self) -> u32 {
        self.threshold
    }
    /// Initial upper bound for reconnect delay.
    pub fn base(self) -> Duration {
        self.base
    }
    /// Maximum reconnect delay.
    pub fn cap(self) -> Duration {
        self.cap
    }
    /// Compute a delay using a caller-supplied uniform sample in [0, 1].
    ///
    /// # Errors
    /// Returns [`PolicyError`] for fractions outside the unit interval.
    pub fn jitter(self, attempt: u32, sample: f64) -> Result<Duration, PolicyError> {
        if !(0.0..=1.0).contains(&sample) {
            return Err(PolicyError("invalid jitter sample"));
        }
        let upper = self.base.saturating_mul(1 << attempt.min(30)).min(self.cap);
        Ok(Duration::try_from_secs_f64(upper.as_secs_f64() * sample)
            .unwrap_or(upper)
            .min(upper))
    }
}

/// A transport failure counter shared across calls to the same channel.
#[derive(Debug)]
pub struct FailureTracker {
    threshold: u32,
    failures: AtomicU32,
}
impl FailureTracker {
    /// A zero threshold disables counting.
    pub fn new(threshold: u32) -> Self {
        Self {
            threshold,
            failures: AtomicU32::new(0),
        }
    }
    /// Increment the count and report whether the threshold was reached.
    pub fn record_failure(&self) -> bool {
        if self.threshold == 0 {
            return false;
        }
        // Only the counter is shared. It does not publish other state.
        let mut old = self.failures.load(Relaxed);
        loop {
            let next = old.saturating_add(1);
            match self
                .failures
                .compare_exchange_weak(old, next, Relaxed, Relaxed)
            {
                Ok(_) => return next >= self.threshold,
                Err(current) => old = current,
            }
        }
    }
    /// Clear the streak after a working channel delivers a response.
    pub fn record_success(&self) {
        self.failures.store(0, Relaxed)
    }
    /// Current number of successive transport failures.
    pub fn consecutive_failures(&self) -> u32 {
        self.failures.load(Relaxed)
    }
    /// Count only worker transport errors. A delivered message resets the streak.
    pub fn record_worker_error(&self, code: Code) -> bool {
        worker_transport_failure(code) && self.record_failure()
    }
}

/// Deadlines for explicit waits are caller timeouts.
pub fn client_transport_failure(method: &str, code: Code) -> bool {
    code == Code::Unavailable
        || (code == Code::DeadlineExceeded
            && !matches!(
                method,
                "/TaskHubSidecarService/WaitForInstanceStart"
                    | "/TaskHubSidecarService/WaitForInstanceCompletion"
            ))
}

/// Classify worker RPC errors independently of workflow failures.
pub fn worker_transport_failure(code: Code) -> bool {
    matches!(code, Code::Unavailable | Code::DeadlineExceeded)
}

/// Why a worker stopped receiving messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEnd {
    /// The scheduler closed the stream without sending a message.
    BeforeFirstMessage,
    /// The scheduler closed a previously active stream.
    AfterMessage,
    /// No message arrived before the idle deadline.
    SilentDisconnect,
}
impl StreamEnd {
    /// Distinguish an idle timeout from a clean end of stream.
    pub fn classify(saw_message: bool, timed_out: bool) -> Self {
        if timed_out {
            Self::SilentDisconnect
        } else if saw_message {
            Self::AfterMessage
        } else {
            Self::BeforeFirstMessage
        }
    }
}
impl fmt::Display for StreamEnd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BeforeFirstMessage => "work stream closed before the first message",
            Self::AfterMessage => "work stream closed after delivering messages",
            Self::SilentDisconnect => "work stream idle timeout",
        })
    }
}
impl std::error::Error for StreamEnd {}

/// Unary channel recovery state. A cloned client tracks its own failures.
#[derive(Debug)]
pub struct ClientRecovery {
    policy: ClientPolicy,
    tracker: FailureTracker,
    replaced_at: Option<std::time::Instant>,
}

impl ClientRecovery {
    /// Start a fresh sequence of client calls.
    pub fn new(policy: ClientPolicy) -> Self {
        Self {
            policy,
            tracker: FailureTracker::new(policy.threshold),
            replaced_at: None,
        }
    }
    /// Count of uninterrupted transport failures on this handle.
    pub fn consecutive_failures(&self) -> u32 {
        self.tracker.consecutive_failures()
    }

    /// Apply one completed unary result. Replacement only affects future calls.
    ///
    /// # Errors
    /// A caller's wait deadline yields [`std::io::ErrorKind::TimedOut`].
    /// Other RPC errors preserve the original [`tonic::Status`].
    pub fn finish<T>(
        &mut self,
        method: &str,
        result: Result<T, tonic::Status>,
        now: std::time::Instant,
        replace: impl FnOnce(),
    ) -> anyhow::Result<T> {
        let error = match result {
            Ok(value) => {
                self.tracker.record_success();
                return Ok(value);
            }
            Err(status) => status,
        };
        if !client_transport_failure(method, error.code()) {
            self.tracker.record_success();
            // The transport reports its own expired deadline as a cancellation.
            let expired = std::iter::successors(std::error::Error::source(&error), |e| e.source())
                .any(|cause| cause.is::<tonic::TimeoutExpired>());
            if expired || error.code() == Code::DeadlineExceeded {
                return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, error).into());
            }
        } else if self.tracker.record_failure() {
            let ready = self
                .replaced_at
                .is_none_or(|last| now.saturating_duration_since(last) >= self.policy.min_interval);
            if ready {
                replace();
                self.replaced_at = Some(now);
                self.tracker.record_success();
            }
        }
        Err(error.into())
    }
}

impl Clone for ClientRecovery {
    fn clone(&self) -> Self {
        Self::new(self.policy)
    }
}

impl Default for ClientRecovery {
    fn default() -> Self {
        Self::new(ClientPolicy::default())
    }
}
