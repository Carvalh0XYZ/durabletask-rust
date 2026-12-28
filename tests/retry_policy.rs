// Pinned durabletask-go/task/retry_policy_test.go and orchestrator_test.go.
use durabletask::{
    retry_policy::{RetryOptions, RetryOutcome, RetryPolicy},
    wire::TaskFailureDetails,
};
use prost_types::Timestamp;
use std::{
    ptr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

const SECOND: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * SECOND;

fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

fn failure() -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "TestError".into(),
        error_message: "failed".into(),
        ..Default::default()
    }
}

#[test]
fn validation_does_not_mutate_the_caller() {
    let policy = RetryPolicy {
        initial_retry_interval_ns: SECOND,
        ..Default::default()
    };

    policy.validate().unwrap();

    assert_eq!(policy.max_attempts, 0);
    assert_eq!(policy.backoff_coefficient, 0.0);
    assert_eq!(policy.max_retry_interval_ns, 0);
    assert_eq!(policy.retry_timeout_ns, 0);
    assert!(policy.handle.is_none());
}

#[test]
fn call_options_capture_independent_normalized_policies() {
    let mut caller = RetryPolicy {
        initial_retry_interval_ns: SECOND,
        ..Default::default()
    };
    let first = RetryOptions::activity(&caller).unwrap();
    let second = RetryOptions::sub_orchestration(&caller).unwrap();
    caller.initial_retry_interval_ns = 60 * MINUTE;
    caller.max_attempts = 99;

    assert!(!ptr::eq(first.policy(), second.policy()));
    for policy in [first.policy(), second.policy()] {
        assert!(!ptr::eq(policy, &caller));
        assert_eq!(policy.initial_retry_interval_ns, SECOND);
        assert_eq!(policy.max_attempts, 1);
        assert_eq!(policy.backoff_coefficient, 1.0);
        assert_eq!(policy.max_retry_interval_ns, i64::MAX);
        assert_eq!(policy.retry_timeout_ns, i64::MAX);
        assert!(policy.handle.is_some());
    }
    assert_eq!(caller.normalized().unwrap().as_policy().max_attempts, 99);
}

#[test]
fn invalid_initial_interval_and_negative_defaults() {
    for initial in [0, -1] {
        let policy = RetryPolicy {
            initial_retry_interval_ns: initial,
            ..Default::default()
        };
        assert!(policy.validate().is_err());
        assert!(policy.normalized().is_err());
    }

    let policy = RetryPolicy {
        initial_retry_interval_ns: 1,
        max_attempts: -1,
        backoff_coefficient: -0.5,
        max_retry_interval_ns: -1,
        retry_timeout_ns: -1,
        handle: None,
    }
    .normalized()
    .unwrap();
    assert_eq!(policy.as_policy().max_attempts, 1);
    assert_eq!(policy.as_policy().backoff_coefficient, 1.0);
    assert_eq!(policy.as_policy().max_retry_interval_ns, i64::MAX);
    assert_eq!(policy.as_policy().retry_timeout_ns, i64::MAX);
}

#[test]
fn delay_may_reach_but_never_cross_the_deadline() {
    let failure = failure();
    let mut policy = RetryPolicy {
        max_attempts: 3,
        initial_retry_interval_ns: 20 * SECOND,
        backoff_coefficient: 1.0,
        max_retry_interval_ns: MINUTE,
        retry_timeout_ns: MINUTE,
        handle: Some(Arc::new(|_| true)),
    };
    let delay = |policy: &RetryPolicy, now| {
        policy
            .normalized()
            .unwrap()
            .next_delay(at(now), 0, at(0), RetryOutcome::Failed(&failure))
    };

    assert_eq!(delay(&policy, 50), Duration::ZERO);
    policy.initial_retry_interval_ns = 10 * SECOND;
    assert_eq!(delay(&policy, 50), Duration::from_secs(10));
    assert_eq!(delay(&policy, 60), Duration::ZERO);
}

#[test]
fn exponential_backoff_obeys_cap_and_timeout() {
    let failure = failure();
    let first = at(1_700_000_000);
    let now = at(first.seconds + 60);
    for (attempt, coefficient, timeout, expected) in [
        (0, 2.0, 120, 2),
        (1, 2.0, 120, 4),
        (2, 2.0, 120, 8),
        (3, 2.0, 120, 10),
        (3, 2.0, 30, 0),
        (3, 1.0, 120, 2),
    ] {
        let policy = RetryPolicy {
            max_attempts: 3,
            initial_retry_interval_ns: 2 * SECOND,
            backoff_coefficient: coefficient,
            max_retry_interval_ns: 10 * SECOND,
            retry_timeout_ns: timeout * SECOND,
            handle: Some(Arc::new(|_| true)),
        }
        .normalized()
        .unwrap();

        let delay = policy.next_delay(now, attempt, first, RetryOutcome::Failed(&failure));
        assert_eq!(
            delay,
            Duration::from_secs(expected),
            "attempt {attempt}, timeout {timeout}"
        );
    }
}

#[test]
fn positive_durations_preserve_nanoseconds_and_saturate() {
    let first = at(1_700_000_000);
    let failure = TaskFailureDetails {
        error_type: "Transient".into(),
        error_message: "retry".into(),
        ..Default::default()
    };
    const MAX: i64 = i64::MAX;
    // Initial ns, coefficient, attempt, cap ns, timeout ns, elapsed ns, expected ns.
    for (initial, coefficient, attempt, cap, timeout, elapsed, expected) in [
        (500_000, 0.0, 0, 0, 0, 0, 500_000),
        (1_500_000, 0.5, 1, 0, 0, 0, 750_000),
        (1, 0.5, 1, 0, 0, 0, 1),
        (SECOND, 0.01, 1000, 0, 0, 0, 1),
        (MAX - 31, 1.0, 8, 0, 0, 0, MAX - 31),
        (SECOND, f64::MAX, 2, 0, 0, 0, MAX),
        (SECOND, f64::MAX, 2, 1_234_000, 0, 0, 1_234_000),
        (1_000_000, 2.0, 3, 500_000, 0, 0, 500_000),
        (500_000, 0.0, 0, 0, 1_000_000, 500_000, 500_000),
        (500_000, 0.0, 0, 0, 1_000_000, 500_001, 0),
    ] {
        let policy = RetryPolicy {
            max_attempts: 3,
            initial_retry_interval_ns: initial,
            backoff_coefficient: coefficient,
            max_retry_interval_ns: cap,
            retry_timeout_ns: timeout,
            handle: None,
        }
        .normalized()
        .unwrap();

        let now = Timestamp {
            nanos: elapsed,
            ..first
        };
        let delay = policy.next_delay(now, attempt, first, RetryOutcome::Failed(&failure));
        assert_eq!(
            delay.as_nanos(),
            u128::try_from(expected).unwrap(),
            "{initial} ns, attempt {attempt}"
        );
    }
}

#[test]
fn cancellation_and_non_retriable_failures_bypass_the_handler() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let policy = RetryPolicy {
        max_attempts: 3,
        initial_retry_interval_ns: SECOND,
        backoff_coefficient: 1.0,
        max_retry_interval_ns: SECOND,
        retry_timeout_ns: MINUTE,
        handle: Some(Arc::new(move |_| {
            counter.fetch_add(1, Relaxed);
            true
        })),
    }
    .normalized()
    .unwrap();
    let missing = TaskFailureDetails {
        error_type: "ActivityTaskNotFound".into(),
        error_message: "missing".into(),
        is_non_retriable: true,
        ..Default::default()
    };

    for outcome in [
        RetryOutcome::Failed(&missing),
        RetryOutcome::Canceled,
        RetryOutcome::MissingDetails,
    ] {
        assert_eq!(policy.next_delay(at(0), 0, at(0), outcome), Duration::ZERO);
    }
    assert_eq!(calls.load(Relaxed), 0);
}

#[test]
fn handler_can_veto_a_retry_with_history_context() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let policy = RetryPolicy {
        initial_retry_interval_ns: SECOND,
        max_attempts: 3,
        retry_timeout_ns: MINUTE,
        handle: Some(Arc::new(move |ctx| {
            counter.fetch_add(1, Relaxed);
            assert_eq!(ctx.last_attempt_number, 2);
            assert_eq!(ctx.last_failure.error_message, "failed");
            assert_eq!(ctx.total_retry_time, Duration::ZERO);
            false
        })),
        ..Default::default()
    }
    .normalized()
    .unwrap();

    let details = failure();
    let outcome = RetryOutcome::Failed(&details);
    assert_eq!(
        policy.next_delay(at(99), 1, at(100), outcome),
        Duration::ZERO
    );
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(
        policy.next_delay(at(160), 0, at(100), outcome),
        Duration::ZERO
    );
    assert_eq!(calls.load(Relaxed), 1);
}

#[test]
fn captured_options_ignore_concurrent_caller_mutation() {
    let mut caller = RetryPolicy {
        initial_retry_interval_ns: SECOND,
        max_attempts: 3,
        ..Default::default()
    };
    let options = RetryOptions::activity(&caller).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 1..=10_000 {
                caller.initial_retry_interval_ns = i * 1_000_000;
                caller.max_attempts = i;
                std::hint::black_box(&caller);
            }
        });
        for _ in 0..1_000 {
            let configured = options.clone();
            assert_eq!(configured.policy().initial_retry_interval_ns, SECOND);
            assert_eq!(configured.policy().max_attempts, 3);
        }
    });
}
