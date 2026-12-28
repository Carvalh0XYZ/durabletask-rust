//! Replay the same decisions through old and new history using generated DTS messages.
use anyhow::Result;
use chrono::DateTime;
use durabletask::{
    Context, Retry, Workflow,
    retry_policy::{RetryOptions, RetryPolicy},
    rollover::RolloverProtocol as Protocol,
    task_cancel::Scopes,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::time::Duration;

const CLOCK: Timestamp = Timestamp {
    seconds: 0,
    nanos: 123_456_789,
};

struct Script<const VERSIONED: bool, F>(F);

impl<const VERSIONED: bool, F> Workflow for Script<VERSIONED, F>
where
    F: Fn(&mut Context<'_>, Value) -> Result<Value>,
{
    const NAME: &'static str = "context-test";
    const VERSION: &'static str = if VERSIONED { "v2" } else { "" };
    const ACTIVITIES: &'static [&'static str] = &["noop", "dummy_activity"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        (self.0)(ctx, input)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!("inline replay cannot execute activities")
    }
}

fn run<const VERSIONED: bool>(
    protocol: Protocol,
    request: OrchestratorRequest,
    workflow: impl Fn(&mut Context<'_>, Value) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    protocol.replay_turn(&Script::<VERSIONED, _>(workflow), request)
}

fn record(event_id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        // A non-clock record must never set workflow time.
        timestamp: Some(Timestamp {
            seconds: 999,
            nanos: 0,
        }),
        event_type: Some(event),
    }
}

fn marker(timestamp: Timestamp) -> HistoryEvent {
    HistoryEvent {
        timestamp: Some(timestamp),
        ..record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}))
    }
}

fn start(version: Option<&str>, input: Option<&str>) -> ExecutionStartedEvent {
    ExecutionStartedEvent {
        name: "context-test".into(),
        version: version.map(str::to_owned),
        input: input.map(str::to_owned),
        ..Default::default()
    }
}

fn started(start: ExecutionStartedEvent) -> HistoryEvent {
    record(-1, Event::ExecutionStarted(start))
}

fn parent(id: &str, task_scheduled_id: i32) -> ParentInstanceInfo {
    ParentInstanceInfo {
        task_scheduled_id,
        name: Some("parent".into()),
        version: Some("parent-version".into()),
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: id.into(),
            execution_id: Some("parent-execution".into()),
        }),
    }
}

fn turn(instance: &str, events: &[HistoryEvent], split: usize) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: instance.into(),
        past_events: events[..split].to_vec(),
        new_events: events[split..].to_vec(),
        ..Default::default()
    }
}

fn action(response: &OrchestratorResponse, id: i32) -> &Action {
    let [one] = response.actions.as_slice() else {
        panic!("expected one action")
    };
    assert_eq!(one.id, id);
    one.orchestrator_action_type.as_ref().unwrap()
}

fn result(response: &OrchestratorResponse, id: i32) -> &str {
    let Action::CompleteOrchestration(end) = action(response, id) else {
        panic!("expected completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    assert!(end.failure_details.is_none());
    end.result.as_deref().unwrap()
}

fn once() -> Retry {
    Retry {
        attempts: 1,
        delay: Duration::ZERO,
    }
}

#[test]
fn python_exposes_parent_and_preserves_absent_and_empty_identity_fields() -> Result<()> {
    for (parent_info, expected) in [
        (
            Some(parent("parent-instance-42", 1)),
            Some("parent-instance-42"),
        ),
        (None, None),
        (Some(ParentInstanceInfo::default()), None),
        (Some(parent("", 1)), Some("")),
    ] {
        for version in [None, Some("")] {
            let mut begin = start(version, None);
            begin.parent_instance = parent_info.clone();
            let request = turn("abc123", &[started(begin)], 0);
            let response = run::<false>(Protocol::Python, request, |ctx, _| {
                assert_eq!(ctx.parent_instance_id(), expected);
                assert_eq!(ctx.version(), version);
                Ok(json!("done"))
            })?;
            assert_eq!(result(&response, 1), r#""done""#);
        }
    }
    Ok(())
}

#[test]
fn go_context_reads_persisted_identity_and_fields_across_worker_changes() -> Result<()> {
    let mut fields = std::collections::HashMap::from([("tenant".into(), "alpha".into())]);
    let mut metadata = CreateInstanceRequest::default();
    metadata.add_context_fields(&fields)?;
    fields.insert("tenant".into(), "mutated".into());
    let mut begin = start(Some("v2"), None);
    begin.parent_instance = Some(parent("parent-instance", 4));
    begin.tags = metadata.tags;
    begin.tags.insert(
        "__durabletask.context.parent_instance_id".into(),
        "stale".into(),
    );
    let events = [marker(CLOCK), started(begin)];
    let replay = |worker: &str| {
        let mut request = turn("context-instance", &events, 0);
        request.properties.insert(
            "worker".into(),
            prost_types::Value {
                kind: Some(prost_types::value::Kind::StringValue(worker.into())),
            },
        );
        run::<true>(Protocol::Go, request, |ctx, _| {
            Ok(json!({
                "Info": {
                    "InstanceID": ctx.instance_id, "Name": ctx.name(),
                    "Version": ctx.version(), "ParentInstanceID": ctx.parent_instance_id()
                },
                "Fields": ctx.context_fields(),
            }))
        })
    };
    let first = replay("first-worker")?;
    assert_eq!(first, replay("second-worker")?);
    assert_eq!(
        serde_json::from_str::<Value>(result(&first, 0))?,
        json!({
            "Info": {
                "InstanceID": "context-instance", "Name": "context-test",
                "Version": "v2", "ParentInstanceID": "parent-instance"
            },
            "Fields": {"tenant": "alpha"}
        })
    );
    let wrong = turn("context-instance", &events, 0);
    assert!(run::<false>(Protocol::Go, wrong, |_, _| panic!("wrong registration")).is_err());
    Ok(())
}

#[test]
fn python_inputs_include_the_durable_microsecond_clock_and_live_flag() -> Result<()> {
    let events = [marker(CLOCK), started(start(None, Some("42")))];
    let response = run::<false>(
        Protocol::Python,
        turn("abc123", &events, 0),
        |ctx, input| {
            let time = ctx.current_utc_datetime()?;
            assert_eq!(time.nanos, 123_456_000);
            let utc = DateTime::from_timestamp(time.seconds, time.nanos.try_into()?).unwrap();
            Ok(json!([
                input,
                ctx.instance_id,
                utc.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
                ctx.is_replaying()
            ]))
        },
    )?;
    assert_eq!(
        result(&response, 1),
        r#"[42,"abc123","1970-01-01 00:00:00.123456",false]"#
    );
    Ok(())
}

#[test]
fn completed_marker_and_uuid_do_not_advance_the_python_action_sequence() -> Result<()> {
    let events = [
        marker(CLOCK),
        started(start(None, Some("42"))),
        record(
            -1,
            Event::OrchestratorCompleted(OrchestratorCompletedEvent {}),
        ),
    ];
    let response = run::<false>(
        Protocol::Python,
        turn("abc123", &events, 0),
        |ctx, input| {
            let _id = ctx.new_uuid()?;
            ctx.activity("dummy_activity", input, once())
        },
    )?;
    let Action::ScheduleTask(task) = action(&response, 1) else {
        panic!("expected activity")
    };
    assert_eq!(task.name, "dummy_activity");
    assert_eq!(task.input.as_deref(), Some("42"));
    Ok(())
}

#[test]
fn python_timer_uses_the_context_clock_and_resumes_at_the_same_deadline() -> Result<()> {
    let now = Timestamp {
        seconds: 1_577_880_000,
        nanos: 0,
    }; // 2020-01-01 12:00 UTC
    let due = Timestamp {
        seconds: 1_577_880_001,
        nanos: 0,
    };
    let mut history = vec![marker(now), started(start(None, None))];
    let response = run::<false>(Protocol::Python, turn("abc123", &history, 0), |ctx, _| {
        assert_eq!(ctx.current_utc_datetime()?, now);
        assert!(!ctx.is_replaying());
        ctx.timer(Duration::from_secs(1))?;
        Ok(json!("done"))
    })?;
    let Action::CreateTimer(timer) = action(&response, 1) else {
        panic!("expected timer")
    };
    assert_eq!(timer.fire_at, Some(due));
    history.extend([
        record(
            1,
            Event::TimerCreated(TimerCreatedEvent { fire_at: Some(due) }),
        ),
        record(
            -1,
            Event::TimerFired(TimerFiredEvent {
                timer_id: 1,
                fire_at: Some(due),
            }),
        ),
    ]);
    for limit in [0, 259_200_000_000_000] {
        let response = run::<false>(Protocol::Python, turn("abc123", &history, 3), |ctx, _| {
            assert!(ctx.is_replaying());
            ctx.timer_with_limit(1_000_000_000, limit)?;
            assert!(!ctx.is_replaying());
            assert_eq!(ctx.current_utc_datetime()?, now);
            Ok(json!("done"))
        })?;
        assert_eq!(result(&response, 2), r#""done""#);
    }
    Ok(())
}

// Independent UUIDv5 vectors for the Go namespace and Python's OID-derived namespace.
#[test]
fn uuid_sequence_survives_redelivery_activity_replay_and_history_repartitioning() -> Result<()> {
    for (protocol, id, first, second, same_clock, later_clock) in [
        (
            Protocol::Go,
            0,
            "82c6f1f6-0d5b-5207-af3c-d172a5a62304",
            "e7a7b10d-18a6-5d06-b673-603c4aa71199",
            "1ce34968-9929-5ff6-9d4d-491bd42fa194",
            "77270c8f-bf9b-5603-918f-ed807660e44d",
        ),
        (
            Protocol::Python,
            1,
            "f5b6776a-c3d2-5f4e-b620-a5af63724567",
            "7e06ad21-0635-5b67-83dd-5de62836067c",
            "ef905610-44d2-51fd-a99f-58abb5c1940f",
            "55d44fa5-8ab0-5642-8b6f-0092aeb569c6",
        ),
    ] {
        let initial = [marker(CLOCK), started(start(Some("v2"), None))];
        let execute = |history: &[HistoryEvent], split: usize| {
            run::<true>(protocol, turn("instance", history, split), |ctx, _| {
                assert_eq!(ctx.is_replaying(), split > 1);
                let one = ctx.new_uuid()?;
                let two = ctx.new_guid()?;
                ctx.set_status(json!([one, two]));
                ctx.activity("noop", json!(one), once())?;
                assert_eq!(ctx.is_replaying(), split == history.len());
                Ok(json!([one, two, ctx.new_uuid()?]))
            })
        };
        let pending = execute(&initial, 0)?;
        let Action::ScheduleTask(task) = action(&pending, id) else {
            panic!("expected noop")
        };
        assert_eq!(task.input, Some(json!(first).to_string()));
        assert_eq!(
            pending.custom_status,
            Some(json!([first, second]).to_string())
        );
        assert_eq!(pending, execute(&initial, initial.len())?);
        for (seconds, third) in [(0, same_clock), (10, later_clock)] {
            let mut events = initial.to_vec();
            events.extend([
                record(
                    id,
                    Event::TaskScheduled(TaskScheduledEvent {
                        name: "noop".into(),
                        version: Some("v2".into()),
                        input: Some(json!(first).to_string()),
                        ..Default::default()
                    }),
                ),
                record(
                    -1,
                    Event::OrchestratorCompleted(OrchestratorCompletedEvent {}),
                ),
                marker(Timestamp { seconds, ..CLOCK }),
                record(
                    -1,
                    Event::TaskCompleted(TaskCompletedEvent {
                        task_scheduled_id: id,
                        result: None,
                    }),
                ),
            ]);
            let response = execute(&events, 4)?;
            assert_eq!(
                result(&response, id + 1),
                json!([first, second, third]).to_string()
            );
            assert_eq!(response.custom_status, pending.custom_status);
            for split in 0..=events.len() {
                assert_eq!(execute(&events, split)?, response);
            }
        }
    }
    Ok(())
}

#[test]
fn instance_and_pre_epoch_clock_select_distinct_uuid_streams() -> Result<()> {
    for (protocol, id, other, before_epoch) in [
        (
            Protocol::Go,
            0,
            "120b3289-3459-5430-aebe-cdef51241e8f",
            "dd244018-e21e-56ca-bfcf-785a49401174",
        ),
        (
            Protocol::Python,
            1,
            "dd89c2f1-2465-5d12-a794-79a463a6f2e8",
            "8cab0801-969a-59df-b64c-5135492dcc41",
        ),
    ] {
        for (instance, seconds, expected) in
            [("instance-2", 0, other), ("instance", -1, before_epoch)]
        {
            let events = [
                marker(Timestamp { seconds, ..CLOCK }),
                started(start(None, None)),
            ];
            let response = run::<false>(protocol, turn(instance, &events, 0), |ctx, _| {
                let utc = ctx.current_utc_datetime()?;
                assert_eq!(utc.seconds, seconds);
                assert_eq!(
                    utc.nanos,
                    if protocol == Protocol::Go {
                        123_456_789
                    } else {
                        123_456_000
                    }
                );
                Ok(json!(ctx.new_guid()?))
            })?;
            assert_eq!(result(&response, id), json!(expected).to_string());
        }
    }
    Ok(())
}

#[test]
fn buffered_delivery_does_not_rewind_the_live_clock_or_replay_flag() -> Result<()> {
    let signal = |name: &str, value: &str| {
        record(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: name.into(),
                input: Some(value.into()),
            }),
        )
    };
    let now = Timestamp {
        seconds: 12,
        nanos: 0,
    };
    let events = [
        marker(CLOCK),
        started(start(None, None)),
        signal("earlier", "41"),
        marker(now),
        signal("resume", "1"),
    ];
    let response = run::<false>(Protocol::Go, turn("instance", &events, 3), |ctx, _| {
        assert!(ctx.is_replaying());
        assert_eq!(ctx.current_utc_datetime()?, CLOCK);
        let live = ctx.wait_event("resume")?;
        assert!(!ctx.is_replaying());
        assert_eq!(ctx.current_utc_datetime()?, now);
        let old = ctx.wait_event("earlier")?;
        assert!(!ctx.is_replaying());
        assert_eq!(ctx.current_utc_datetime()?, now);
        Ok(json!([live, old]))
    })?;
    assert_eq!(result(&response, 0), "[1,41]");
    Ok(())
}

#[test]
fn absent_marker_and_missing_timestamp_use_the_pinned_clock_defaults() -> Result<()> {
    for (protocol, id, seconds, version) in [
        (Protocol::Go, 0, -62_135_596_800, Some("")),
        (Protocol::Python, 1, -30_610_224_000, None),
    ] {
        let mut events = vec![started(start(None, None))];
        for expected in [seconds, 0] {
            let response = run::<false>(protocol, turn("instance", &events, 0), |ctx, _| {
                assert_eq!(ctx.version(), version);
                assert_eq!(ctx.parent_instance_id(), None);
                assert_eq!(
                    ctx.current_utc_datetime()?,
                    Timestamp {
                        seconds: expected,
                        nanos: 0
                    }
                );
                Ok(json!("done"))
            })?;
            assert_eq!(result(&response, id), r#""done""#);
            events.insert(
                0,
                HistoryEvent {
                    timestamp: None,
                    ..marker(CLOCK)
                },
            );
        }
    }
    Ok(())
}

#[test]
fn invalid_clock_cannot_consume_the_next_uuid_or_be_silently_rounded() -> Result<()> {
    for invalid in [
        Timestamp {
            seconds: -62_135_596_801,
            nanos: 0,
        },
        Timestamp {
            seconds: 253_402_300_800,
            nanos: 0,
        },
        Timestamp {
            seconds: 0,
            nanos: -1,
        },
        Timestamp {
            seconds: 0,
            nanos: 1_000_000_000,
        },
    ] {
        let events = [
            marker(invalid),
            started(start(None, None)),
            marker(CLOCK),
            record(
                -1,
                Event::EventRaised(EventRaisedEvent {
                    name: "ok".into(),
                    input: None,
                }),
            ),
        ];
        for (protocol, id, first) in [
            (Protocol::Go, 0, "82c6f1f6-0d5b-5207-af3c-d172a5a62304"),
            (Protocol::Python, 1, "f5b6776a-c3d2-5f4e-b620-a5af63724567"),
        ] {
            let response = run::<false>(protocol, turn("instance", &events, 2), |ctx, _| {
                assert!(ctx.current_utc_datetime().is_err());
                assert!(ctx.new_uuid().is_err());
                ctx.wait_event("ok")?;
                Ok(json!(ctx.new_uuid()?))
            })?;
            assert_eq!(result(&response, id), json!(first).to_string());
        }
    }
    Ok(())
}

#[test]
fn suspension_prevents_allocating_more_ids_in_the_current_turn() -> Result<()> {
    let events = [marker(CLOCK), started(start(None, None))];
    let response = run::<false>(Protocol::Go, turn("instance", &events, 0), |ctx, _| {
        assert!(ctx.wait_event("later").is_err());
        assert!(ctx.new_guid().is_err());
        Ok(Value::Null)
    })?;
    assert!(response.actions.is_empty());
    Ok(())
}

// A timer, a retry delay and a wait with a limit need the clock. Any other step
// replays past a bad one, because the next delivery can bring a good clock.
#[test]
fn only_a_step_that_needs_the_clock_rejects_a_bad_one() -> Result<()> {
    let hour = Duration::from_secs(3600);
    let bad = marker(Timestamp {
        seconds: i64::MAX,
        nanos: 0,
    });
    let raised = |name: &str| {
        record(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: name.into(),
                input: Some("7".into()),
            }),
        )
    };
    let retried = |timeout: i64, outcome: Event| {
        let events = [
            bad.clone(),
            started(start(None, None)),
            record(
                0,
                Event::TaskScheduled(TaskScheduledEvent {
                    name: "noop".into(),
                    ..Default::default()
                }),
            ),
            marker(CLOCK),
            record(-1, outcome),
        ];
        run::<false>(Protocol::Go, turn("instance", &events, 3), move |ctx, _| {
            let policy = RetryPolicy {
                max_attempts: 2,
                initial_retry_interval_ns: 1_000_000_000,
                retry_timeout_ns: timeout,
                ..Default::default()
            };
            ctx.call_with_retry("noop", None, &RetryOptions::activity(&policy)?)
        })
    };
    let done = Event::TaskCompleted(TaskCompletedEvent {
        task_scheduled_id: 0,
        result: Some("7".into()),
    });
    let failed = Event::TaskFailed(TaskFailedEvent {
        task_scheduled_id: 0,
        failure_details: Some(TaskFailureDetails::default()),
    });
    assert_eq!(result(&retried(1, done)?, 1), "7");
    let Action::CreateTimer(timer) = action(&retried(0, failed.clone())?, 1).clone() else {
        panic!("expected a retry delay")
    };
    assert_eq!(
        timer.fire_at,
        Some(Timestamp {
            seconds: 1,
            ..CLOCK
        })
    );
    // The limit counts from the first attempt, which has no usable time.
    assert!(retried(i64::MAX - 1, failed).is_err());

    let events = [bad, started(start(None, None)), raised("a"), raised("b")];
    let buffered = run::<false>(Protocol::Go, turn("instance", &events, 0), |ctx, _| {
        ctx.wait_event("b")?;
        Ok(json!(
            ctx.wait_any_event(&["a"], hour)?.map(|(_, value)| value)
        ))
    })?;
    assert_eq!(result(&buffered, 0), "7");
    for protocol in [Protocol::Go, Protocol::Python] {
        for limited in [false, true] {
            let request = turn("instance", &events[..2], 0);
            let response = run::<false>(protocol, request, |ctx, _| {
                if limited {
                    ctx.wait_any_event(&["a"], hour)?;
                } else {
                    ctx.timer(hour)?;
                }
                Ok(Value::Null)
            });
            assert!(response.is_err(), "{protocol:?} {limited}");
        }
    }
    Ok(())
}

// A plain workflow serves one version, which is its worker default in Go
// replay. Pinned Python sends no version without a configured default.
#[test]
fn a_plain_workflow_sends_its_own_version_to_a_child_in_go_only() -> Result<()> {
    let events = [marker(CLOCK), started(start(Some("v2"), None))];
    let retried = |ctx: &mut Context<'_>, _: Value| {
        let policy = RetryPolicy {
            initial_retry_interval_ns: 1,
            ..Default::default()
        };
        let options = RetryOptions::sub_orchestration(&policy)?;
        ctx.call_with_retry("child", None, &options)
    };
    let scoped = |ctx: &mut Context<'_>, _: Value| {
        let mut scopes = Scopes::new(ctx)?;
        scopes.sub_orchestration(&scopes.root(), "child")?;
        Ok(Value::Null)
    };
    let request = || turn("instance", &events, 0);
    for (response, id, version) in [
        (
            run::<true>(Protocol::Go, request(), retried)?,
            0,
            Some("v2"),
        ),
        (run::<true>(Protocol::Go, request(), scoped)?, 0, Some("v2")),
        (run::<true>(Protocol::Python, request(), retried)?, 1, None),
    ] {
        let Action::CreateSubOrchestration(child) = action(&response, id) else {
            panic!("expected a child")
        };
        assert_eq!(child.version.as_deref(), version);
    }
    Ok(())
}
