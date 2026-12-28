// Port of durabletask-python tests/durabletask/test_{grpc,worker}_resiliency.py.
use durabletask::resilience::{
    ClientPolicy, FailureTracker, StreamEnd, WorkerPolicy, client_transport_failure,
    worker_transport_failure,
};
use std::time::Duration;
use tonic::Code;

#[test]
fn worker_defaults_and_disabled_limits() {
    let policy = WorkerPolicy::default();
    assert_eq!(policy.hello_timeout(), Duration::from_secs(30));
    assert_eq!(policy.idle_timeout(), Some(Duration::from_secs(120)));
    assert_eq!(policy.threshold(), 5);
    assert_eq!(policy.base(), Duration::from_secs(1));
    assert_eq!(policy.cap(), Duration::from_secs(30));
    let disabled = WorkerPolicy::new(30., 0., 0, 1., 30.).unwrap();
    assert_eq!(disabled.idle_timeout(), None);
    assert_eq!(disabled.threshold(), 0);
}

#[test]
fn worker_rejects_invalid_timeouts_threshold_and_backoff() {
    for (values, message) in [
        ((0., 120., 5, 1., 30.), "hello_timeout_seconds must be > 0"),
        (
            (30., -1., 5, 1., 30.),
            "silent_disconnect_timeout_seconds must be >= 0",
        ),
        (
            (30., 120., -1, 1., 30.),
            "channel_recreate_failure_threshold must be >= 0",
        ),
        (
            (30., 120., 5, 0., 30.),
            "reconnect_backoff_base_seconds must be > 0",
        ),
        (
            (30., 120., 5, 1., 0.),
            "reconnect_backoff_cap_seconds must be > 0",
        ),
        (
            (30., 120., 5, 5., 1.),
            "reconnect_backoff_cap_seconds must be >= reconnect_backoff_base_seconds",
        ),
    ] {
        let (hello, idle, threshold, base, cap) = values;
        assert_eq!(
            WorkerPolicy::new(hello, idle, threshold, base, cap)
                .unwrap_err()
                .to_string(),
            message
        );
    }
}

#[test]
fn client_default_and_invalid_limits() {
    let policy = ClientPolicy::default();
    assert_eq!(policy.threshold(), 5);
    assert_eq!(policy.min_recreate_interval(), Duration::from_secs(30));
    assert_eq!(
        ClientPolicy::new(-1, 30.).unwrap_err().to_string(),
        "channel_recreate_failure_threshold must be >= 0"
    );
    assert_eq!(
        ClientPolicy::new(5, -1.).unwrap_err().to_string(),
        "min_recreate_interval_seconds must be >= 0"
    );
}

#[test]
fn jitter_stays_capped_for_long_outages() {
    let policy = WorkerPolicy::default();
    for attempt in [10, 1000] {
        assert_eq!(policy.jitter(attempt, 1.).unwrap(), Duration::from_secs(30));
    }
    assert_eq!(policy.jitter(3, 0.25).unwrap(), Duration::from_secs(2));
    assert!(policy.jitter(0, f64::NAN).is_err());
}

#[test]
fn failures_trip_at_threshold_and_success_resets() {
    let tracker = FailureTracker::new(3);
    assert!(!tracker.record_failure());
    assert!(!tracker.record_failure());
    assert!(tracker.record_failure());
    tracker.record_success();
    assert_eq!(tracker.consecutive_failures(), 0);
}

#[test]
fn disabled_threshold_never_counts() {
    let tracker = FailureTracker::new(0);
    for _ in 0..3 {
        assert!(!tracker.record_failure());
    }
    assert_eq!(tracker.consecutive_failures(), 0);
}

#[test]
fn concurrent_increments_preserve_every_failure() {
    let tracker = FailureTracker::new(10_000);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..500 {
                    tracker.record_failure();
                }
            });
        }
    });
    assert_eq!(tracker.consecutive_failures(), 4000);
}

#[test]
fn client_wait_deadlines_are_not_outages() {
    for method in [
        "/TaskHubSidecarService/WaitForInstanceStart",
        "/TaskHubSidecarService/WaitForInstanceCompletion",
    ] {
        assert!(!client_transport_failure(method, Code::DeadlineExceeded));
    }
    assert!(client_transport_failure(
        "/TaskHubSidecarService/StartInstance",
        Code::DeadlineExceeded
    ));
    assert!(client_transport_failure(
        "/TaskHubSidecarService/GetInstance",
        Code::Unavailable
    ));
}

#[test]
fn worker_counts_only_transport_errors() {
    let policy = WorkerPolicy::new(30., 120., 2, 1., 30.).unwrap();
    let tracker = FailureTracker::new(policy.threshold());
    assert!(worker_transport_failure(Code::Unavailable));
    assert!(worker_transport_failure(Code::DeadlineExceeded));
    assert!(!worker_transport_failure(Code::Unauthenticated));
    assert!(!worker_transport_failure(Code::NotFound));
    assert!(!tracker.record_worker_error(Code::Unavailable));
    assert!(!tracker.record_worker_error(Code::Unauthenticated));
    assert_eq!(tracker.consecutive_failures(), 1);
}

#[test]
fn idle_disconnect_differs_from_graceful_eof() {
    assert_eq!(
        StreamEnd::classify(false, false),
        StreamEnd::BeforeFirstMessage
    );
    assert_eq!(StreamEnd::classify(true, false), StreamEnd::AfterMessage);
    assert_eq!(
        StreamEnd::classify(false, true),
        StreamEnd::SilentDisconnect
    );
}

use durabletask::resilience::ClientRecovery;
use std::time::Instant;
use tonic::Status;
const GET: &str = "/TaskHubSidecarService/GetInstance";

fn after_outage() -> ClientRecovery {
    let mut recovery = ClientRecovery::new(ClientPolicy::new(2, 30.).unwrap());
    let err = recovery
        .finish::<()>(
            GET,
            Err(Status::unavailable("outage")),
            Instant::now(),
            || panic!("early replacement"),
        )
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::Unavailable
    );
    assert_eq!(recovery.consecutive_failures(), 1);
    recovery
}

#[test]
fn long_poll_deadlines_reset_prior_failure() {
    for method in [
        "/TaskHubSidecarService/WaitForInstanceStart",
        "/TaskHubSidecarService/WaitForInstanceCompletion",
    ] {
        let mut recovery = after_outage();
        let err = recovery
            .finish::<()>(
                method,
                Err(Status::deadline_exceeded("wait")),
                Instant::now(),
                || panic!("unexpected replacement"),
            )
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert_eq!(recovery.consecutive_failures(), 0);
    }
}

#[test]
fn missing_instance_response_resets_prior_failure() {
    let mut recovery = after_outage();
    let result = recovery
        .finish(GET, Ok(None::<u8>), Instant::now(), || {
            panic!("unexpected replacement")
        })
        .unwrap();
    assert_eq!(result, None);
    assert_eq!(recovery.consecutive_failures(), 0);
}

#[test]
fn application_error_resets_prior_failure() {
    let mut recovery = after_outage();
    let err = recovery
        .finish::<()>(
            GET,
            Err(Status::invalid_argument("bad ID")),
            Instant::now(),
            || panic!("unexpected replacement"),
        )
        .unwrap_err();
    assert_eq!(
        err.downcast_ref::<Status>().unwrap().code(),
        Code::InvalidArgument
    );
    assert_eq!(recovery.consecutive_failures(), 0);
}

#[test]
fn repeated_outages_respect_replacement_cooldown() {
    let mut recovery = ClientRecovery::new(ClientPolicy::new(1, 30.).unwrap());
    let epoch = Instant::now();
    let mut generation = 1;
    for (seconds, expected) in [(100, 2), (101, 2), (131, 3)] {
        let result = recovery.finish::<()>(
            GET,
            Err(Status::unavailable("outage")),
            epoch + Duration::from_secs(seconds),
            || generation += 1,
        );
        assert_eq!(
            result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
            Code::Unavailable
        );
        assert_eq!(generation, expected);
    }
}
