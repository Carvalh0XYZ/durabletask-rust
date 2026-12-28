//! Behavioral cases from durabletask-go/api, internal/historyconv and samples.
use anyhow::Result;
use durabletask::{
    Context, HistoryError, HistoryQuery, ReplayLogLevel as Level, Retry, Workflow,
    history_readers::HistoryReader,
    replay_turn,
    retained_content::{
        MetadataReader, RetainedContent, RetainedSize, clone_tags, default_logger,
        diagnostic_logger, retained_size, verify_replay_output, verify_timer_history,
    },
    reuse_policy,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::HashMap, rc::Rc, time::Duration};

fn event(event_id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id,
        event_type: Some(kind),
        ..Default::default()
    }
}

fn failure_carriers() -> [HistoryEvent; 5] {
    let details = || {
        Some(TaskFailureDetails {
            error_message: "offline".into(),
            ..Default::default()
        })
    };
    [
        Event::ExecutionCompleted(ExecutionCompletedEvent {
            orchestration_status: OrchestrationStatus::Failed.into(),
            failure_details: details(),
            ..Default::default()
        }),
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 1,
            failure_details: details(),
        }),
        Event::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
            task_scheduled_id: 1,
            failure_details: details(),
        }),
        Event::EntityOperationFailed(EntityOperationFailedEvent {
            request_id: "call".into(),
            failure_details: details(),
        }),
        Event::HistoryState(HistoryStateEvent {
            orchestration_state: Some(OrchestrationState {
                failure_details: details(),
                ..Default::default()
            }),
        }),
    ]
    .map(|kind| event(-1, kind))
}

fn check_properties<T: RetainedContent>(make: impl Fn(usize) -> T) {
    let property = |n| HashMap::from([("value".to_owned(), make(n))]);
    for record in failure_carriers() {
        let large = property(4096);
        let small = property(0);
        assert!(retained_size(&record, &large) >= retained_size(&record, &small) + 4096);
        for limit in [1024, 2048] {
            let result = HistoryQuery::new("", 0, limit)
                .unwrap()
                .collect_with_details("instance", [(record.clone(), property(4096))]);
            let Err(error) = result else {
                panic!("oversized history must be rejected")
            };
            assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
        }
        let (snapshot, properties) = HistoryQuery::new("", 0, 2048)
            .unwrap()
            .collect_with_details("instance", [(record, small)])
            .unwrap();
        assert_eq!(snapshot.events.len(), 1);
        assert!(properties[0].contains_key("value"));
    }
}

#[test]
fn reserved_byte_buffers() {
    check_properties(Vec::<u8>::with_capacity);
}

#[test]
fn structured_failure_properties() {
    struct Report {
        message: String,
    }
    impl RetainedContent for Report {
        fn visit(&self, size: &mut RetainedSize) {
            size.child(&self.message);
        }
    }
    check_properties(|n| {
        Box::new(Report {
            message: "x".repeat(n),
        })
    });
}

#[test]
fn consumed_list_still_owns_messages() {
    // A reader may have consumed the entire batch while its storage remains alive.
    struct Batch {
        messages: Vec<String>,
        next: usize,
    }
    impl Batch {
        fn remaining(&self) -> &[String] {
            &self.messages[self.next..]
        }
    }
    impl RetainedContent for Batch {
        fn visit(&self, size: &mut RetainedSize) {
            size.child(&self.messages);
        }
    }
    check_properties(|n| {
        let batch = Batch {
            messages: vec!["x".repeat(n)],
            next: 1,
        };
        assert!(batch.remaining().is_empty());
        batch
    });
}

fn task() -> HistoryEvent {
    event(
        -1,
        Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: 0,
            failure_details: Some(Default::default()),
        }),
    )
}
fn prefix() -> HistoryEvent {
    event(
        -1,
        Event::GenericEvent(GenericEvent {
            data: Some("small".into()),
        }),
    )
}
fn rejects_at_maximum<T: RetainedContent>(details: T) {
    let bad = task();
    assert_eq!(retained_size(&bad, &details), (1 << 30) + 1);
    let result = HistoryQuery::new("", 0, 1 << 30)
        .unwrap()
        .collect_with_details("instance", [(prefix(), None), (bad, Some(details))]);
    let Err(error) = result else {
        panic!("oversized history must be rejected")
    };
    assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
}

#[test]
fn repeated_subtree_saturates_without_materializing_copies() {
    let mut node: Rc<dyn RetainedContent> = Rc::new("x".repeat(1 << 20));
    for _ in 0..12 {
        node = Rc::new(vec![node.clone(), node]);
    }
    rejects_at_maximum(HashMap::from([("value".to_owned(), node)]));
}

#[test]
fn self_referential_map() {
    type Properties = HashMap<String, Rc<dyn RetainedContent>>;
    let map = Rc::new(RefCell::new(Properties::new()));
    map.borrow_mut().insert("self".into(), map.clone());
    rejects_at_maximum(map.clone());
    map.borrow_mut().clear();
}

#[test]
fn self_referential_list() {
    let list: Rc<RefCell<Vec<Rc<dyn RetainedContent>>>> = Rc::default();
    list.borrow_mut().push(list.clone());
    rejects_at_maximum(HashMap::from([("value".to_owned(), list.clone())]));
    list.borrow_mut().clear();
}

#[test]
fn self_referential_pointer() {
    let pointer: Rc<RefCell<Option<Rc<dyn RetainedContent>>>> = Rc::default();
    pointer.replace(Some(pointer.clone()));
    rejects_at_maximum(HashMap::from([("value".to_owned(), pointer.clone())]));
    pointer.take();
}

#[test]
fn recursive_failure_source() {
    #[derive(Debug)]
    struct Loop;
    impl std::fmt::Display for Loop {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("cyclic cause")
        }
    }
    impl std::error::Error for Loop {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(self)
        }
    }
    let ordinary: Box<dyn std::error::Error> = Box::new(std::io::Error::other("ordinary failure"));
    assert!(
        HistoryQuery::new("", 0, 2048)
            .unwrap()
            .collect_with_details("instance", [(task(), ordinary)])
            .is_ok()
    );
    let error: Box<dyn std::error::Error> = Box::new(Loop);
    rejects_at_maximum(error);
}

#[test]
fn cumulative_budget_pin_and_exclusive_borrow() -> Result<()> {
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some("a".into()),
            }),
            ..Default::default()
        }),
    );
    let make = || {
        [
            (start.clone(), String::from("start")),
            (task(), String::from("failure")),
        ]
    };
    let bytes = make()
        .iter()
        .map(|(event, detail)| retained_size(event, detail))
        .sum::<usize>() as i64;
    let (snapshot, details) =
        HistoryQuery::new("a", 2, bytes)?.collect_with_details("instance", make())?;
    assert_eq!(snapshot.execution_id.as_deref(), Some("a"));
    assert_eq!(snapshot.events, [start.clone(), task()]);
    assert_eq!(details, ["start", "failure"]);
    for (pin, limit, budget, expected) in [
        ("a", 2, bytes - 1, HistoryError::LimitExceeded),
        ("a", 1, bytes, HistoryError::LimitExceeded),
        ("b", 2, bytes, HistoryError::ExecutionMismatch),
    ] {
        let error = HistoryQuery::new(pin, limit, budget)?
            .collect_with_details("instance", make())
            .unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&expected));
    }
    let busy = Rc::new(RefCell::new("active".to_owned()));
    let _guard = busy.borrow_mut();
    rejects_at_maximum(busy.clone());
    Ok(())
}

#[test]
fn diagnostic_records_preserve_level_and_message() {
    let records = RefCell::new(Vec::new());
    let log = diagnostic_logger(|level, text| records.borrow_mut().push((level, text.to_owned())));
    log.debug_parts(&["a", "b"]);
    log.debug_fmt(format_args!("a={}", 1));
    log.info_parts(&["a", "b"]);
    log.info_fmt(format_args!("a={}", 1));
    log.warn_parts(&["a", "b"]);
    log.warn_fmt(format_args!("a={}", 1));
    log.error_parts(&["a", "b"]);
    log.error_fmt(format_args!("a={}", 1));
    let expected: Vec<_> = [Level::Debug, Level::Info, Level::Warning, Level::Error]
        .into_iter()
        .flat_map(|level| [(level, "ab".to_owned()), (level, "a=1".to_owned())])
        .collect();
    assert_eq!(records.into_inner(), expected);
    struct Suppressed;
    impl std::fmt::Display for Suppressed {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("replay must not format diagnostics")
        }
    }
    let muted =
        durabletask::ReplaySafeLogger::new(|| true, |_| true, |_, _| panic!("replay reached sink"));
    muted.debug_fmt(format_args!("{}", Suppressed));
}

#[test]
fn default_diagnostics_support_every_level() {
    let log = default_logger();
    log.debug_parts(&["d"]);
    log.debug_fmt(format_args!("d={}", 1));
    log.info_parts(&["i"]);
    log.info_fmt(format_args!("i={}", 1));
    log.warn_parts(&["w"]);
    log.warn_fmt(format_args!("w={}", 1));
    log.error_parts(&["e"]);
    log.error_fmt(format_args!("e={}", 1));
}

#[test]
fn metadata_uses_one_configured_decoder() -> Result<()> {
    let mut calls = Vec::new();
    let mut reader = MetadataReader::new(|s: &str| {
        calls.push(s.to_owned());
        Ok::<_, anyhow::Error>(s.to_owned())
    });
    let state = OrchestrationState {
        input: Some("input".into()),
        output: Some("output".into()),
        custom_status: Some("status".into()),
        ..Default::default()
    };
    let entity = EntityMetadata {
        serialized_state: Some("state".into()),
        ..Default::default()
    };
    assert_eq!(reader.input(&state)?.as_deref(), Some("input"));
    assert_eq!(reader.output(&state)?.as_deref(), Some("output"));
    assert_eq!(reader.custom_status(&state)?.as_deref(), Some("status"));
    assert!(reader.entity_state(&entity, false)?.is_none());
    assert_eq!(
        reader.entity_state(&entity, true)?.as_deref(),
        Some("state")
    );
    assert_eq!(calls, ["input", "output", "status", "state"]);
    let mut rejecting = MetadataReader::new(|_: &str| Err::<String, _>("converter failed"));
    assert_eq!(
        rejecting.input(&OrchestrationState {
            input: Some("42".into()),
            ..Default::default()
        }),
        Err("converter failed")
    );
    Ok(())
}

#[test]
fn context_tags_are_owned_and_empty_maps_are_absent() {
    assert!(clone_tags(None).is_none());
    assert!(clone_tags(Some(&HashMap::new())).is_none());
    let request = CreateInstanceRequest {
        tags: HashMap::from([("empty".into(), String::new())]),
        ..Default::default()
    };
    let mut copy = clone_tags(Some(&request.tags)).unwrap();
    assert_eq!(copy["empty"], "");
    copy.insert("empty".into(), "changed".into());
    assert_eq!(request.tags["empty"], "");
}

#[test]
fn stable_statuses_drive_reuse() -> Result<()> {
    let statuses = include_str!("../proto/orchestrator_service.proto")
        .split_once("enum OrchestrationStatus {")
        .unwrap()
        .1
        .split_once('}')
        .unwrap()
        .0;
    let all: Vec<_> = statuses
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(name, _)| OrchestrationStatus::from_str_name(name.trim()).unwrap())
        .collect();
    let policy = reuse_policy(&[])?;
    assert_eq!(policy.replaceable_status.len() + 1, all.len());
    for status in all {
        let stable = status != OrchestrationStatus::ContinuedAsNew;
        assert_eq!(
            policy.replaceable_status.contains(&i32::from(status)),
            stable
        );
        assert_eq!(reuse_policy(&[status.into()]).is_ok(), stable);
    }
    Ok(())
}

fn created(id: i32, deadline: Timestamp) -> HistoryEvent {
    event(
        id,
        Event::TimerCreated(TimerCreatedEvent {
            fire_at: Some(deadline),
        }),
    )
}
fn fired(id: i32, deadline: Timestamp) -> HistoryEvent {
    event(
        -1,
        Event::TimerFired(TimerFiredEvent {
            timer_id: id,
            fire_at: Some(deadline),
        }),
    )
}
#[test]
fn physical_timer_records_must_pair() -> Result<()> {
    let deadline = Timestamp {
        seconds: 10,
        nanos: 0,
    };
    let c = created(7, deadline);
    let f = fired(7, deadline);
    verify_timer_history(&[c.clone(), f.clone()], deadline, deadline)?;
    for events in [
        vec![],
        vec![c.clone()],
        vec![f.clone()],
        vec![c.clone(), f.clone(), f.clone()],
        vec![
            c.clone(),
            fired(
                7,
                Timestamp {
                    seconds: 11,
                    nanos: 0,
                },
            ),
        ],
        vec![c, fired(8, deadline)],
    ] {
        assert!(verify_timer_history(&events, deadline, deadline).is_err());
    }
    Ok(())
}

struct Timers;
impl Workflow for Timers {
    const NAME: &'static str = "TimerOrchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["RecordStableObservation"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let delay = input["delay"].as_i64().unwrap();
        let start = ctx.current_utc_datetime()?;
        let first = ctx.new_guid()?;
        let deadline = Timestamp {
            seconds: start.seconds + delay / 1_000_000_000,
            nanos: start.nanos,
        };
        ctx.timer_with_limit(delay, 2_000_000_000)?;
        let observed = ctx.current_utc_datetime()?;
        let second = ctx.new_guid()?;
        let input =
            json!({"startedAt":start.to_string(),"deadline":deadline.to_string(),"guid":first});
        let recorded = ctx.activity(
            "RecordStableObservation",
            input,
            Retry {
                attempts: 1,
                delay: Duration::ZERO,
            },
        )?;
        Ok(
            json!({"startedAt":start.to_string(),"deadline":deadline.to_string(),"firedAt":observed.to_string(),"firstGuid":first,"secondGuid":second,"recorded":recorded}),
        )
    }
    fn activity(&self, _: &str, _: i32, _: &str, input: Value) -> Result<Value> {
        Ok(input)
    }
}
fn turn(past: &[HistoryEvent], new: &[HistoryEvent]) -> Result<OrchestratorAction> {
    let mut response = replay_turn(
        &Timers,
        OrchestratorRequest {
            instance_id: "instance".into(),
            past_events: past.to_vec(),
            new_events: new.to_vec(),
            ..Default::default()
        },
    )?;
    assert_eq!(response.actions.len(), 1);
    Ok(response.actions.pop().unwrap())
}
#[test]
fn late_delivery_advances_logical_timer_and_preserves_observation() -> Result<()> {
    let time = |seconds| Timestamp::date_time(2026, 9, 14, 12, 0, seconds).unwrap();
    let marker = |ts| HistoryEvent {
        timestamp: Some(ts),
        ..event(-1, Event::OrchestratorStarted(Default::default()))
    };
    let mut past = vec![
        marker(time(0)),
        event(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: Timers::NAME.into(),
                input: Some(json!({"delay":5_000_000_000_i64}).to_string()),
                orchestration_instance: Some(OrchestrationInstance {
                    instance_id: "instance".into(),
                    execution_id: Some("run".into()),
                }),
                ..Default::default()
            }),
        ),
    ];
    let timer = turn(&[], &past)?;
    let Some(Action::CreateTimer(t)) = timer.orchestrator_action_type else {
        panic!("expected timer")
    };
    assert_eq!(t.fire_at, Some(time(2)));
    past.push(created(timer.id, time(2)));
    let late = [marker(time(6)), fired(timer.id, time(2))];
    let activity = turn(&past, &late)?;
    let Some(Action::ScheduleTask(task)) = activity.orchestrator_action_type else {
        panic!("expected activity")
    };
    assert_eq!(task.name, "RecordStableObservation");
    let output = Timers.activity(
        "instance",
        activity.id,
        &task.name,
        serde_json::from_str(task.input.as_deref().unwrap())?,
    )?;
    past.extend(late);
    past.push(event(
        activity.id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: task.name,
            version: task.version,
            input: task.input,
            ..Default::default()
        }),
    ));
    let delivered = [
        marker(time(6)),
        event(
            -1,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: activity.id,
                result: Some(output.to_string()),
            }),
        ),
    ];
    let Some(Action::CompleteOrchestration(end)) =
        turn(&past, &delivered)?.orchestrator_action_type
    else {
        panic!("expected completion")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Completed)
    );
    let result: Value = serde_json::from_str(end.result.as_deref().unwrap())?;
    assert_eq!(result["deadline"], time(5).to_string());
    assert_eq!(result["firedAt"], time(6).to_string());
    assert_eq!(result["startedAt"], time(0).to_string());
    assert_ne!(result["firstGuid"], result["secondGuid"]);
    assert_eq!(
        result["recorded"],
        json!({"guid":result["firstGuid"],"deadline":result["deadline"],"startedAt":result["startedAt"]})
    );
    past.extend(delivered);
    let mut reader = HistoryReader::default();
    let records = past
        .iter()
        .map(|e| reader.decode(&e.encode_to_vec()))
        .collect::<Result<Vec<_>, _>>()?;
    let snapshot = HistoryQuery::new("run", 0, 0)?.collect_retained("instance", records)?;
    verify_timer_history(&snapshot.events, time(5), time(6))?;
    assert!(
        verify_timer_history(&snapshot.events, time(5), time(4))
            .unwrap_err()
            .to_string()
            .contains("before logical deadline")
    );
    Ok(())
}

#[test]
fn replay_analysis_binds_activity_to_durable_id() -> Result<()> {
    let output = json!({
        "startedAt": "1970-01-01T00:00:01Z",
        "durableId": "guid",
        "activityOut": "activity:safe-counterpart|guid"
    });
    let mut state = OrchestrationState {
        output: Some(output.to_string()),
        ..Default::default()
    };
    verify_replay_output(&state, "safe-counterpart")?;
    for invalid in [
        json!({}),
        json!({"startedAt":"1970-01-01T00:00:01Z","durableId":"guid","activityOut":"activity:safe-counterpart|different-guid"}),
        json!({"startedAt":"0001-01-01T00:00:00Z","durableId":"guid","activityOut":"activity:safe-counterpart|guid"}),
        json!({"startedAt":"1970-01-01T00:00:01Z","durableId":"","activityOut":"activity:safe-counterpart|"}),
    ] {
        state.output = Some(invalid.to_string());
        assert!(verify_replay_output(&state, "safe-counterpart").is_err());
    }
    Ok(())
}

#[test]
fn execution_start_charges_retained_task_failure() -> Result<()> {
    let start = event(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some("execution".into()),
            }),
            ..Default::default()
        }),
    );
    let failure = |message: String| TaskFailedEvent {
        task_scheduled_id: 7,
        failure_details: Some(TaskFailureDetails {
            error_message: message,
            ..Default::default()
        }),
    };
    let collect = |budget, detail| {
        HistoryQuery::new("execution", 1, budget)?
            .collect_with_details("instance", [(start.clone(), detail)])
    };
    let small = failure("offline".into());
    let (history, details) = collect(1024, small.clone())?;
    assert_eq!(history.events.as_slice(), std::slice::from_ref(&start));
    assert_eq!(details, [small]);

    let message = "x".repeat(4096);
    let allocation = message.as_ptr();
    let large = failure(message);
    let exact = i64::try_from(retained_size(&start, &large))?;
    assert!(exact > 4096);
    let short = large.clone();
    let short_budget = i64::try_from(retained_size(&start, &short))? - 1;
    for (budget, detail) in [(1024, large.clone()), (short_budget, short)] {
        let error = collect(budget, detail).unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
    }
    let (history, details) = collect(exact, large)?;
    assert_eq!(history.execution_id.as_deref(), Some("execution"));
    assert_eq!(history.events, [start]);
    let [retained] = details.as_slice() else {
        panic!("expected exactly one retained task failure")
    };
    assert_eq!(retained.task_scheduled_id, 7);
    let text = &retained.failure_details.as_ref().unwrap().error_message;
    assert_eq!(text, &"x".repeat(4096));
    assert_eq!(text.as_ptr(), allocation);
    Ok(())
}

#[test]
fn attached_failures_charge_spare_capacity_properties_and_causes() -> Result<()> {
    let query = HistoryQuery::new("", 1, 2048)?;
    let mut cleared = "x".repeat(4096);
    cleared.clear();
    let report = prost_types::Struct {
        fields: [("message".into(), prost_types::Value::from("x".repeat(4096)))].into(),
    };
    let nested = prost_types::Value::from(vec![prost_types::Value {
        kind: Some(prost_types::value::Kind::StructValue(report)),
    }]);
    for detail in [
        TaskFailureDetails {
            error_message: cleared,
            ..Default::default()
        },
        TaskFailureDetails {
            properties: [("report".into(), nested)].into(),
            ..Default::default()
        },
        TaskFailureDetails {
            inner_failure: Some(Box::new(TaskFailureDetails {
                stack_trace: Some("x".repeat(4096)),
                ..Default::default()
            })),
            ..Default::default()
        },
    ] {
        let error = query
            .collect_with_details("instance", [(prefix(), detail)])
            .unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&HistoryError::LimitExceeded));
    }
    let mut chain = TaskFailureDetails::default();
    for _ in 1..32 {
        chain = TaskFailureDetails {
            inner_failure: Some(Box::new(chain)),
            ..Default::default()
        };
    }
    HistoryQuery::new("", 1, 1 << 30)?
        .collect_with_details("instance", [(prefix(), chain.clone())])?;
    rejects_at_maximum(TaskFailureDetails {
        inner_failure: Some(Box::new(chain)),
        ..Default::default()
    });
    Ok(())
}
