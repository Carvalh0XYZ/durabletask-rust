use anyhow::Result;
use durabletask::{
    VersionMatch,
    wire::{ActivityFilter, EntityFilter, OrchestrationFilter, WorkItemFilters},
    worker_options::{Backoff, Filters, Registry, Selection, VersionPolicy, WorkerOptions},
};
use std::time::Duration;

const MS: i64 = 1_000_000;
const SECOND: i64 = 1_000 * MS;
const HOUR: i64 = 3_600 * SECOND;
const REJECT: &str = "\0__durabletask_reject_all__";

#[test]
fn concurrency_limits() -> Result<()> {
    let max = i64::from(i32::MAX);
    for bad in [0, -1, max + 1] {
        for (kind, limits) in [
            ("orchestration", [bad, 1, 1]),
            ("activity", [1, bad, 1]),
            ("entity", [1, 1, bad]),
        ] {
            let options = WorkerOptions {
                orchestrations: limits[0],
                activities: limits[1],
                entities: limits[2],
                ..Default::default()
            };
            let error = options.prepare(Registry::default()).unwrap_err();
            assert!(error.to_string().contains(kind), "{error}");
        }
    }
    let request = WorkerOptions {
        orchestrations: max,
        activities: 1,
        entities: max - 1,
        ..Default::default()
    }
    .prepare(Registry::default())?
    .request();
    assert_eq!(request.max_concurrent_orchestration_work_items, i32::MAX);
    assert_eq!(request.max_concurrent_activity_work_items, 1);
    assert_eq!(request.max_concurrent_entity_work_items, i32::MAX - 1);
    Ok(())
}

#[test]
fn invalid_timing() -> Result<()> {
    let defaults = WorkerOptions::default();
    for (option, reason) in [
        (
            WorkerOptions {
                hello_ns: 0,
                ..defaults.clone()
            },
            "hello",
        ),
        (
            WorkerOptions {
                idle_ns: -SECOND,
                ..defaults.clone()
            },
            "idle",
        ),
        (
            WorkerOptions {
                rpc_ns: 0,
                ..defaults.clone()
            },
            "rpc",
        ),
        (
            WorkerOptions {
                reconnect_ns: (0, SECOND),
                ..defaults.clone()
            },
            "reconnect",
        ),
        (
            WorkerOptions {
                reconnect_ns: (SECOND, MS),
                ..defaults.clone()
            },
            "reconnect",
        ),
        (
            WorkerOptions {
                retry_attempts: 0,
                retry_ns: (SECOND, SECOND),
                ..defaults.clone()
            },
            "attempts",
        ),
        (
            WorkerOptions {
                retry_attempts: 3,
                retry_ns: (0, SECOND),
                ..defaults.clone()
            },
            "retry",
        ),
        (
            WorkerOptions {
                retry_attempts: 3,
                retry_ns: (SECOND, MS),
                ..defaults.clone()
            },
            "retry",
        ),
        (
            WorkerOptions {
                timer_ns: Some(-SECOND),
                ..defaults.clone()
            },
            "timer",
        ),
    ] {
        let error = option.prepare(Registry::default()).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
    let prepared = WorkerOptions {
        timer_ns: Some(0),
        retry_ns: (SECOND, SECOND),
        ..defaults
    }
    .prepare(Registry::default())?;
    assert_eq!(prepared.timer_interval, Some(Duration::from_secs(259_200)));
    assert_eq!(prepared.retry.delay(30), Duration::from_secs(1));
    Ok(())
}

#[test]
fn capability_selection() -> Result<()> {
    for code in [0, 9999, 4, 3] {
        let error = WorkerOptions {
            capabilities: vec![code],
            ..Default::default()
        }
        .prepare(Registry::default())
        .unwrap_err();
        assert!(error.to_string().contains("capability"), "{error}");
    }
    let worker = WorkerOptions {
        capabilities: vec![1, 2, 1],
        ..Default::default()
    }
    .prepare(Registry::default())?;
    assert_eq!(worker.request().capabilities, [1, 2]);
    Ok(())
}

#[test]
fn reconnect_schedule() -> Result<()> {
    let mut schedule = Backoff::new(200 * MS, SECOND)?;
    let expected = [200, 400, 800, 1000, 1000, 1000].map(Duration::from_millis);
    assert_eq!(expected, std::array::from_fn(|_| schedule.next_delay()));
    schedule.reset();
    assert_eq!(schedule.next_delay(), expected[0]);
    let mut repeat = Backoff::new(200 * MS, SECOND)?;
    assert_eq!(expected, std::array::from_fn(|_| repeat.next_delay()));
    Ok(())
}

#[test]
fn reconnect_jitter() -> Result<()> {
    let mut low = Backoff::new(200 * MS, SECOND)?;
    let mut high = low;
    for (lower, upper) in [(200, 250), (300, 500), (600, 1000), (750, 1000)] {
        assert_eq!(low.next_with_jitter(|_| 0)?, Duration::from_millis(lower));
        assert_eq!(
            high.next_with_jitter(|n| n - 1)?,
            Duration::from_millis(upper)
        );
    }
    assert!(high.next_with_jitter(|n| n).is_err());
    Ok(())
}

#[test]
fn reconnect_saturation() -> Result<()> {
    let mut plain = Backoff::new(HOUR, i64::MAX)?;
    let mut high = plain;
    let min = Duration::from_secs(3600);
    let max = Duration::from_nanos(9_223_372_036_854_775_807);
    let mut previous = min;
    for _ in 0..200 {
        let delay = plain.next_delay();
        assert!((previous..=max).contains(&delay));
        assert!((min..=max).contains(&high.next_with_jitter(|n| n - 1)?));
        previous = delay;
    }
    assert_eq!(previous, max);
    assert_eq!(
        Backoff::new(SECOND, SECOND)?.delay(2),
        Duration::from_secs(1)
    );
    assert_eq!(
        Backoff::new(SECOND, 60 * SECOND)?.delay(2),
        Duration::from_secs(2)
    );
    assert_eq!(Backoff::new(i64::MAX - 1, i64::MAX)?.delay(2), max);
    Ok(())
}

#[test]
fn transient_retry_delays() -> Result<()> {
    let worker = WorkerOptions {
        retry_ns: (100 * MS, 500 * MS),
        ..Default::default()
    }
    .prepare(Registry::default())?;
    let delays: Vec<_> = (1..=6).map(|i| worker.retry.delay(i)).collect();
    assert_eq!(
        delays,
        [100, 200, 400, 500, 500, 500].map(Duration::from_millis)
    );
    let slow = Backoff::new(HOUR, i64::MAX)?;
    for i in 1..=200 {
        assert!(slow.delay(i) >= Duration::from_secs(3600));
    }
    Ok(())
}

fn explicit(filters: Filters) -> WorkerOptions {
    WorkerOptions {
        selection: Selection::Explicit(filters),
        ..Default::default()
    }
}

fn auto(policy: VersionPolicy) -> WorkerOptions {
    WorkerOptions {
        selection: Selection::Automatic,
        policy,
        ..Default::default()
    }
}

fn filters(o: &[&str], a: &[&str], e: &[&str]) -> Filters {
    Filters {
        named: WorkItemFilters {
            orchestrations: o
                .iter()
                .map(|name| OrchestrationFilter::new(name, &[]))
                .collect(),
            activities: a
                .iter()
                .map(|name| ActivityFilter::new(name, &[]))
                .collect(),
            entities: e
                .iter()
                .map(|name| EntityFilter {
                    name: (*name).into(),
                })
                .collect(),
        },
        ..Default::default()
    }
}

#[test]
fn invalid_explicit_filters() {
    for (kind, invalid) in [
        ("orchestration", filters(&[""], &[], &[])),
        ("activity", filters(&[], &[""], &[])),
        ("entity", filters(&[], &[], &[" "])),
        (
            "orchestration",
            Filters {
                reject_orchestrations: true,
                ..filters(&["orchestration"], &[], &[])
            },
        ),
        (
            "activity",
            Filters {
                reject_activities: true,
                ..filters(&[], &["activity"], &[])
            },
        ),
        (
            "entity",
            Filters {
                reject_entities: true,
                ..filters(&[], &[], &["counter"])
            },
        ),
        (
            "orchestration",
            filters(&["Orchestration", "orchestration"], &[], &[]),
        ),
        ("activity", filters(&[], &["Activity", "activity"], &[])),
        ("entity", filters(&[], &[], &["Counter", "counter"])),
    ] {
        let error = explicit(invalid).prepare(Registry::default()).unwrap_err();
        assert!(error.to_string().contains(kind), "{error}");
    }
}

#[test]
fn explicit_names_must_be_registered() -> Result<()> {
    let registry = Registry {
        orchestrations: &[("known", "")],
        ..Default::default()
    };
    let error = explicit(filters(&["unknown"], &[], &[]))
        .prepare(registry)
        .unwrap_err();
    assert!(error.to_string().contains("not registered"), "{error}");
    explicit(filters(&["KNOWN"], &["free"], &[])).prepare(registry)?;
    Ok(())
}

#[test]
fn independent_local_routing() -> Result<()> {
    let registry = Registry::default();
    let worker = explicit(filters(&[], &[], &["Counter"])).prepare(registry)?;
    assert!(worker.routing.orchestration("orchestration", "v1"));
    assert!(worker.routing.activity("activity", "v1"));
    assert!(worker.routing.entity("counter"));
    assert!(!worker.routing.entity("other"));
    let worker = explicit(Filters {
        reject_activities: true,
        ..Default::default()
    })
    .prepare(registry)?;
    assert!(!worker.routing.activity("activity", "v1"));
    assert!(worker.routing.orchestration("orchestration", "v1"));
    assert!(worker.routing.entity("counter"));
    let worker = explicit(Filters {
        reject_activities: true,
        reject_orchestrations: true,
        reject_entities: true,
        ..Default::default()
    })
    .prepare(registry)?;
    let wire = worker.request().work_item_filters.unwrap();
    assert_eq!(wire.orchestrations[0].name, REJECT);
    assert_eq!(wire.activities[0].name, REJECT);
    assert_eq!(wire.entities[0].name, REJECT);
    Ok(())
}

#[test]
fn unrestricted_kind_suppresses_wire_filters() -> Result<()> {
    for input in [
        Filters {
            reject_activities: true,
            ..filters(&[], &[], &["counter"])
        },
        Filters {
            reject_entities: true,
            ..filters(&["named"], &[], &[])
        },
        filters(&["named"], &["named"], &[]),
        Filters::default(),
    ] {
        assert!(
            explicit(input)
                .prepare(Registry::default())?
                .request()
                .work_item_filters
                .is_none()
        );
    }
    let worker = explicit(Filters {
        reject_entities: true,
        ..filters(&["named"], &["named"], &[])
    })
    .prepare(Registry::default())?;
    let wire = worker.request().work_item_filters.unwrap();
    assert_eq!(wire.orchestrations[0].name, "named");
    assert_eq!(wire.activities[0].name, "named");
    assert_eq!(wire.entities[0].name, REJECT);
    Ok(())
}

#[test]
fn wildcard_restricts_only_other_kinds() -> Result<()> {
    let named = &[("mine", "")][..];
    let wildcard = &[("mine", ""), ("*", "")][..];
    for kind in 0..3 {
        let registry = Registry {
            orchestrations: if kind == 0 { wildcard } else { named },
            activities: if kind == 1 { wildcard } else { named },
            entities: if kind == 2 { &["mine", "*"] } else { &["mine"] },
        };
        let worker = auto(VersionPolicy::default()).prepare(registry)?;
        assert!(worker.request().work_item_filters.is_none());
        assert!(worker.routing.orchestration("mine", ""));
        assert!(worker.routing.activity("mine", ""));
        assert!(worker.routing.entity("mine"));
        assert_eq!(worker.routing.orchestration("other", ""), kind == 0);
        assert_eq!(worker.routing.activity("other", ""), kind == 1);
        assert_eq!(worker.routing.entity("other"), kind == 2);
    }
    Ok(())
}

#[test]
fn strict_validation_skips_wildcard_kinds() -> Result<()> {
    let mixed = &[("*", ""), ("named", "1.0")][..];
    for strategy in [VersionMatch::CurrentOrOlder, VersionMatch::Strict] {
        for registry in [
            Registry {
                orchestrations: mixed,
                ..Default::default()
            },
            Registry {
                activities: mixed,
                ..Default::default()
            },
        ] {
            let policy = VersionPolicy::new(strategy, "2.0", "");
            WorkerOptions {
                policy: policy.clone(),
                ..Default::default()
            }
            .prepare(registry)?;
            auto(policy).prepare(registry)?;
        }
    }
    let registry = Registry {
        orchestrations: &[("*", "")],
        activities: &[("named", "1.0")],
        entities: &[],
    };
    let error = auto(VersionPolicy::new(VersionMatch::Strict, "2.0", ""))
        .prepare(registry)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(r#"activity "named" has no registration for strict worker version "2.0""#)
    );
    Ok(())
}

#[test]
fn unversioned_names() -> Result<()> {
    let mut policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "");
    assert!(policy.allow_orchestrations(&["  "]).is_err());
    assert!(policy.allow_activities(&["  "]).is_err());
    policy.allow_activities(&["Alpha", "beta"])?;
    let worker = auto(policy).prepare(Registry {
        activities: &[("alpha", ""), ("BETA", "")],
        ..Default::default()
    })?;
    assert!(worker.routing.activity("alpha", ""));
    assert!(worker.routing.activity("beta", ""));
    assert!(!worker.routing.activity("beta", "1.0"));
    Ok(())
}

#[test]
fn strict_system_tasks() -> Result<()> {
    let registry = Registry {
        orchestrations: &[("system", ""), ("application", "1.0")],
        activities: &[("SystemActivity", ""), ("application", "1.0")],
        entities: &[],
    };
    let mut policy = VersionPolicy::new(VersionMatch::Strict, "1.0", "");
    let blocked = registry.project(&policy);
    assert!(
        blocked
            .named
            .activities
            .contains(&ActivityFilter::new("SystemActivity", &["1.0"]))
    );
    policy.allow_orchestrations(&["system"])?;
    policy.allow_activities(&["systemactivity"])?;
    let allowed = registry.project(&policy);
    assert!(
        allowed
            .named
            .orchestrations
            .contains(&OrchestrationFilter::new("system", &[""]))
    );
    assert!(
        allowed
            .named
            .orchestrations
            .contains(&OrchestrationFilter::new("application", &["1.0"]))
    );
    assert!(
        allowed
            .named
            .activities
            .contains(&ActivityFilter::new("SystemActivity", &[""]))
    );
    assert!(
        allowed
            .named
            .activities
            .contains(&ActivityFilter::new("application", &["1.0"]))
    );
    Ok(())
}

#[test]
fn strict_mixed_tasks() -> Result<()> {
    let tasks = &[("Mixed", ""), ("mixed", "v1"), ("Mixed", "v2")];
    let registry = Registry {
        orchestrations: tasks,
        activities: tasks,
        entities: &[],
    };
    for (version, expected) in [("V1", &["", "V1"][..]), ("", &[""][..])] {
        let mut policy = VersionPolicy::new(VersionMatch::Strict, version, "");
        policy.allow_orchestrations(&["mixed"])?;
        policy.allow_activities(&["mixed"])?;
        let filters = registry.project(&policy);
        assert_eq!(
            filters.named.orchestrations,
            [OrchestrationFilter::new("Mixed", expected)]
        );
        assert_eq!(
            filters.named.activities,
            [ActivityFilter::new("Mixed", expected)]
        );
        let routing = filters.compile()?;
        let wire = routing.wire().unwrap();
        assert_eq!(wire.orchestrations[0].versions, expected);
        assert_eq!(wire.activities[0].versions, expected);
        for (v, want) in [("", true), ("v1", !version.is_empty()), ("v2", false)] {
            assert_eq!(routing.activity("MIXED", v), want);
            assert_eq!(routing.orchestration("MIXED", v), want);
        }
    }
    Ok(())
}

#[test]
fn legacy_fallback_and_strict_registration() {
    let registry = Registry {
        orchestrations: &[("legacy", ""), ("mixed", ""), ("mixed", "v2")],
        activities: &[("activity", "V1")],
        entities: &[],
    };
    let any = registry.project(&VersionPolicy::default());
    assert_eq!(
        any.named.orchestrations,
        [
            OrchestrationFilter::new("legacy", &[]),
            OrchestrationFilter::new("mixed", &["", "v2"]),
        ]
    );
    assert_eq!(
        any.named.activities,
        [ActivityFilter::new("activity", &["V1"])]
    );
    assert!(any.reject_entities);
    let policy = VersionPolicy::new(VersionMatch::Strict, "v3", "");
    let strict = registry.project(&policy);
    assert_eq!(strict.named.orchestrations[0].versions, ["v3"]);
    assert_eq!(strict.named.activities[0].versions, ["v3"]);
    assert!(auto(policy).prepare(registry).is_err());
}

#[test]
fn current_or_older() -> Result<()> {
    type Case<'a> = (&'a str, &'a str, &'a [&'a str], &'a [&'a str]);
    let cases: &[Case<'_>] = &[
        (
            "2.0",
            "",
            &["", "1.0", "2.0", "2.0.0", "10.0"],
            &["", "1.0", "2.0"],
        ),
        ("v2", "", &["", "v1", "V2", "v3"], &["", "v1", "V2"]),
        ("2.0", "", &[""], &["", "2.0"]),
        ("2.0", "1.0", &[""], &["", "1.0", "2.0"]),
        ("v2", "V2", &[""], &["", "v2"]),
        ("2.0", "3.0", &[""], &["", "2.0"]),
        ("2.0", "1.0", &["", "2.0"], &["", "2.0"]),
        ("2.0", "", &["3.0"], &[]),
        ("", "1.0", &["", "1.0"], &[""]),
    ];
    for &(worker, default, versions, expected) in cases {
        let tasks: Vec<_> = versions.iter().map(|v| ("mixed", *v)).collect();
        let registry = Registry {
            orchestrations: &tasks,
            activities: &tasks,
            entities: &[],
        };
        let policy = VersionPolicy::new(VersionMatch::CurrentOrOlder, worker, default);
        let filters = registry.project(&policy);
        let reject = expected.is_empty();
        assert_eq!(filters.reject_activities, reject);
        assert_eq!(filters.reject_orchestrations, reject);
        if reject {
            assert!(filters.named.orchestrations.is_empty() && filters.named.activities.is_empty());
        } else {
            assert_eq!(
                filters.named.orchestrations,
                [OrchestrationFilter::new("mixed", expected)]
            );
            assert_eq!(
                filters.named.activities,
                [ActivityFilter::new("mixed", expected)]
            );
        }
        let prepared = auto(policy).prepare(registry)?;
        let wire = prepared.request().work_item_filters.unwrap();
        let name = if reject { REJECT } else { "mixed" };
        let mut sorted = expected.to_vec();
        sorted.sort_unstable();
        assert_eq!(
            wire.orchestrations,
            [OrchestrationFilter::new(name, &sorted)]
        );
        assert_eq!(wire.activities, [ActivityFilter::new(name, &sorted)]);
        for v in versions.iter().copied().chain([worker, default, "future"]) {
            let want = expected.iter().any(|s| s.eq_ignore_ascii_case(v));
            assert_eq!(prepared.routing.orchestration("mixed", v), want, "{v}");
            assert_eq!(prepared.routing.activity("mixed", v), want, "{v}");
        }
    }
    Ok(())
}
