//! Python orchestration payload and teardown conformance through generated wire messages.
use anyhow::{Result, bail};
use durabletask::{
    Context, EntityId, Workflow,
    dispatch_recovery::{Exception, Settlement, Signal, dispatch, replay},
    payload::{
        MemoryStore, PayloadCodec, PayloadError, PayloadPolicy, PayloadStore, StorageFormat,
    },
    payload_failures::{
        Delivery, LockTurn, VersionFailure, VersionStrategy, externalize, replay_versioned,
        replay_with_payloads,
    },
    rollover::ContinueAsNew,
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, work_item::Request, *,
    },
};
use prost::Message as _;
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    sync::Arc,
    time::Duration,
};

const A: &str = "@counter@a";
const B: &str = "@counter@b";
const START: i64 = 1_767_225_600;

fn record(id: i32, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        event_type: Some(event),
        timestamp: Some(prost_types::Timestamp {
            seconds: START,
            nanos: 0,
        }),
    }
}
fn raised(name: &str, input: Option<&str>) -> HistoryEvent {
    record(
        -1,
        Event::EventRaised(EventRaisedEvent {
            name: name.into(),
            input: input.map(str::to_owned),
        }),
    )
}
fn start() -> Vec<HistoryEvent> {
    vec![
        record(-1, Event::OrchestratorStarted(Default::default())),
        record(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "orchestrator".into(),
                ..Default::default()
            }),
        ),
    ]
}
fn request(past_events: Vec<HistoryEvent>, new_events: Vec<HistoryEvent>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "owner".into(),
        past_events,
        new_events,
        ..Default::default()
    }
}
fn item(req: OrchestratorRequest, token: &str) -> WorkItem {
    WorkItem {
        completion_token: token.into(),
        request: Some(Request::OrchestratorRequest(req)),
    }
}

#[derive(Default)]
struct Sink {
    completed: Vec<OrchestratorResponse>,
    abandoned: Vec<String>,
}
impl Settlement for Sink {
    async fn complete(&mut self, response: OrchestratorResponse) -> Result<()> {
        self.completed.push(response);
        Ok(())
    }
    async fn abandon(&mut self, req: AbandonOrchestrationTaskRequest) -> Result<()> {
        self.abandoned.push(req.completion_token);
        Ok(())
    }
}

fn pair() -> Result<[EntityId; 2]> {
    Ok([EntityId::parse_python(B)?, EntityId::parse_python(A)?])
}
fn message(action: &OrchestratorAction) -> &Message {
    let Some(Action::SendEntityMessage(send)) = &action.orchestrator_action_type else {
        panic!("missing entity message")
    };
    send.entity_message_type.as_ref().unwrap()
}
fn marker(action: &OrchestratorAction, legacy: bool) -> HistoryEvent {
    let (event, target, id) = match message(action) {
        Message::EntityLockRequested(lock) => (
            Event::EntityLockRequested(lock.clone()),
            &lock.lock_set[0],
            Some(&lock.critical_section_id),
        ),
        Message::EntityOperationCalled(call) => (
            Event::EntityOperationCalled(call.clone()),
            call.target_instance_id.as_ref().unwrap(),
            Some(&call.request_id),
        ),
        Message::EntityUnlockSent(unlock) => (
            Event::EntityUnlockSent(unlock.clone()),
            unlock.target_instance_id.as_ref().unwrap(),
            None,
        ),
        _ => panic!("unexpected signal"),
    };
    if legacy {
        record(
            action.id,
            Event::EventSent(EventSentEvent {
                instance_id: target.clone(),
                input: id.map(|id| json!({"id":id}).to_string()),
                ..Default::default()
            }),
        )
    } else {
        record(action.id, event)
    }
}
fn grant(section: &str, legacy: bool) -> HistoryEvent {
    if legacy {
        raised(section, None)
    } else {
        record(
            -1,
            Event::EntityLockGranted(EntityLockGrantedEvent {
                critical_section_id: section.into(),
            }),
        )
    }
}
fn reply(id: &str, legacy: bool) -> HistoryEvent {
    if legacy {
        raised(id, Some(r#"{"result":"42"}"#))
    } else {
        record(
            -1,
            Event::EntityOperationCompleted(EntityOperationCompletedEvent {
                request_id: id.into(),
                output: Some("42".into()),
            }),
        )
    }
}
fn targets(actions: &[OrchestratorAction]) -> Vec<(&str, &str)> {
    actions
        .iter()
        .map(|a| {
            let Message::EntityUnlockSent(u) = message(a) else {
                panic!("expected unlock")
            };
            assert_eq!(u.parent_instance_id.as_deref(), Some("owner"));
            (
                u.critical_section_id.as_str(),
                u.target_instance_id.as_deref().unwrap(),
            )
        })
        .collect()
}
fn end(action: &OrchestratorAction, status: OrchestrationStatus) -> &CompleteOrchestrationAction {
    let Some(Action::CompleteOrchestration(done)) = &action.orchestrator_action_type else {
        panic!("expected completion")
    };
    assert_eq!(done.orchestration_status, i32::from(status));
    done
}
fn failure(response: &OrchestratorResponse, expected: &[(&str, &str)]) {
    assert_eq!(response.instance_id, "owner");
    assert_eq!(response.completion_token, "failure-token");
    assert!(response.custom_status.is_none());
    assert!(response.encoded_len() < 1024);
    let (last, releases) = response.actions.split_last().unwrap();
    assert_eq!(targets(releases), expected);
    assert!(response.actions.windows(2).all(|w| w[0].id < w[1].id));
    let done = end(last, OrchestrationStatus::Failed);
    assert!(done.result.is_none());
    let details = done.failure_details.as_ref().unwrap();
    assert_eq!(
        details.error_type,
        "durabletask.internal.exceptions.PayloadSizeExceededError"
    );
    assert!(details.error_message.contains("exceeds the maximum"));
    assert!(details.is_non_retriable);
    assert!(
        details.stack_trace.is_none()
            && details.inner_failure.is_none()
            && details.properties.is_empty()
    );
}
fn complete(status: OrchestrationStatus, output: &str) -> Action {
    Action::CompleteOrchestration(CompleteOrchestrationAction {
        orchestration_status: status.into(),
        result: Some(output.into()),
        ..Default::default()
    })
}
fn work(input: Option<String>) -> Action {
    Action::ScheduleTask(ScheduleTaskAction {
        name: "after_timeout".into(),
        input,
        ..Default::default()
    })
}
fn large() -> String {
    json!("x".repeat(1024)).to_string()
}

fn acquired(legacy: bool, section: &str) -> Result<LockTurn> {
    let mut locks = LockTurn::new("owner");
    locks.acquire(section, &pair()?)?;
    let [first] = locks.actions() else {
        panic!("expected acquisition")
    };
    assert_eq!(first.id, 1);
    let Message::EntityLockRequested(lock) = message(first) else {
        panic!("missing lock")
    };
    assert_eq!(lock.lock_set, [A, B]);
    let sent = marker(first, legacy);
    assert_eq!(locks.observe(&sent)?, Delivery::Consumed);
    assert_eq!(locks.observe(&grant(section, legacy))?, Delivery::Granted);
    Ok(locks)
}

#[tokio::test]
async fn oversize_fields_release_the_entire_grant_before_one_failed_settlement() -> Result<()> {
    let store = PythonStore::default();
    let codec = PayloadCodec::new(Some(&store), 100, 200)?;
    for completed in [false, true] {
        for mode in ["result", "status", "call", "continue"] {
            let mut history = start();
            let mut first = LockTurn::new("owner");
            first.acquire("section", &pair()?)?;
            history.push(marker(&first.actions()[0], false));
            history.push(grant("section", false));
            if completed {
                let mut second = acquired(false, "section")?;
                second.call("read", &EntityId::parse_python(A)?, "get", None)?;
                history.push(marker(&second.actions()[0], false));
                history.push(reply("read", false));
            }
            let latest = history.split_off(history.len() - 1);
            let mut sink = Sink::default();
            dispatch(
                &mut sink,
                item(request(history, latest), "failure-token"),
                |req, _| {
                    let mut turn = LockTurn::new(&req.instance_id);
                    turn.acquire("section", &pair()?)?;
                    for event in req.past_events.iter().chain(&req.new_events) {
                        match turn.observe(event)? {
                            Delivery::Granted if completed => {
                                turn.call("read", &EntityId::parse_python(A)?, "get", None)?
                            }
                            Delivery::Reply { output, .. } => {
                                assert_eq!(output.as_deref(), Some("42"))
                            }
                            _ => {}
                        }
                    }
                    let mut status = None;
                    if mode == "call" {
                        turn.call("add", &EntityId::parse_python(A)?, "add", Some(large()))?;
                    } else {
                        turn.exit()?;
                        if mode == "status" {
                            status = Some(large());
                        }
                        let result = if mode == "continue" || mode == "result" {
                            large()
                        } else {
                            json!("done").to_string()
                        };
                        turn.push(complete(
                            if mode == "continue" {
                                OrchestrationStatus::ContinuedAsNew
                            } else {
                                OrchestrationStatus::Completed
                            },
                            &result,
                        ))?;
                    }
                    turn.prepare(status, &codec).map(Some)
                },
                || unreachable!(),
                |_, e| panic!("{e}"),
            )
            .await?;
            assert!(sink.abandoned.is_empty());
            let [response] = sink.completed.as_slice() else {
                panic!("expected exactly one settlement")
            };
            let order = if completed || mode == "call" {
                [("section", B), ("section", A)]
            } else {
                [("section", A), ("section", B)]
            };
            failure(response, &order);
        }
    }
    Ok(())
}

#[test]
fn pending_call_timeout_releases_only_unconfirmed_members_on_payload_failure() -> Result<()> {
    let store = PythonStore::default();
    let codec = PayloadCodec::new(Some(&store), 100, 200)?;
    for replay_exit in [false, true] {
        for mode in ["result", "status", "activity"] {
            let mut turn = acquired(true, "section")?;
            turn.call("read", &EntityId::parse_python(A)?, "get", None)?;
            let sent = marker(&turn.actions()[0], true);
            assert_eq!(turn.observe(&sent)?, Delivery::Consumed);
            assert_eq!(
                turn.observe(&raised("timeout", None))?,
                Delivery::PassThrough
            );
            turn.exit()?;
            assert_eq!(targets(turn.actions()), [("section", B)]);
            assert_eq!(turn.actions()[0].id, 3);
            if replay_exit {
                let ack = marker(&turn.actions()[0], true);
                assert_eq!(turn.observe(&ack)?, Delivery::Consumed);
                assert_eq!(turn.observe(&raised("fail", None))?, Delivery::PassThrough);
            }
            let status = (mode == "status").then(large);
            turn.push(if mode == "result" {
                complete(OrchestrationStatus::Completed, &large())
            } else {
                work((mode == "activity").then(large))
            })?;
            let mut response = turn.prepare(status, &codec)?;
            response.completion_token = "failure-token".into();
            if replay_exit {
                failure(&response, &[("section", A)])
            } else {
                assert_eq!(response.actions[0].id, 3);
                failure(&response, &[("section", B), ("section", A)]);
            }
        }
    }
    Ok(())
}

#[test]
fn snapshot_keeps_busy_member_without_changing_availability() -> Result<()> {
    let mut turn = acquired(false, "section")?;
    turn.call("one", &EntityId::parse_python(A)?, "get", None)?;
    let sent = marker(&turn.actions()[0], false);
    turn.observe(&sent)?;
    turn.observe(&reply("one", false))?;
    turn.call("two", &EntityId::parse_python(B)?, "get", None)?;
    let snapshot = turn.releases();
    assert_eq!(
        snapshot
            .iter()
            .map(|u| u.target_instance_id.as_deref())
            .collect::<Vec<_>>(),
        [Some(A), Some(B)]
    );
    assert!(
        snapshot
            .iter()
            .all(|u| u.parent_instance_id.as_deref() == Some("owner")
                && u.critical_section_id == "section")
    );
    assert_eq!(turn.available(), [A]);
    assert!(
        turn.call("again", &EntityId::parse_python(B)?, "get", None)
            .is_err()
    );
    turn.call("next", &EntityId::parse_python(A)?, "get", None)?;
    Ok(())
}

#[test]
fn emitted_unlocks_survive_a_second_sections_failed_upload() -> Result<()> {
    let store = PythonStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 200)?;
    let mut turn = acquired(false, "old")?;
    turn.exit()?;
    let emitted = turn.actions().to_vec();
    let second = acquired(false, "new")?;
    let mut call = LockTurn::new("owner");
    call.call("add", &EntityId::parse_python(A)?, "add", Some(large()))?;
    let mut actions = emitted.clone();
    let mut add = call.actions()[0].clone();
    add.id = 4;
    actions.push(add);
    let response = externalize(
        OrchestratorResponse {
            instance_id: "owner".into(),
            actions,
            custom_status: Some("discard".into()),
            ..Default::default()
        },
        second.releases(),
        &codec,
    )?;
    assert_eq!(response.actions[..2], emitted);
    assert_eq!(
        targets(&response.actions[..4]),
        [("old", A), ("old", B), ("new", A), ("new", B)]
    );
    assert_eq!(
        response.actions.iter().map(|a| a.id).collect::<Vec<_>>(),
        [2, 3, 5, 6, 7]
    );
    end(&response.actions[4], OrchestrationStatus::Failed);
    assert!(response.custom_status.is_none());
    Ok(())
}

#[test]
fn pre_lock_results_do_not_reorder_a_later_grant() -> Result<()> {
    for legacy in [false, true] {
        for overlap in [false, true] {
            let mut turn = LockTurn::new("owner");
            let outside = EntityId::parse_python(if overlap { A } else { "@counter@outside" })?;
            turn.call("early", &outside, "get", None)?;
            turn.acquire("section", &pair()?)?;
            let committed: Vec<_> = turn.actions().iter().map(|a| marker(a, legacy)).collect();
            for event in committed {
                assert_eq!(turn.observe(&event)?, Delivery::Consumed);
            }
            let Delivery::Reply {
                output,
                failed: false,
                ..
            } = turn.observe(&reply("early", legacy))?
            else {
                panic!("missing result")
            };
            assert!(turn.actions().is_empty());
            assert_eq!(turn.observe(&grant("section", legacy))?, Delivery::Granted);
            turn.exit()?;
            assert_eq!(targets(turn.actions()), [("section", A), ("section", B)]);
            assert_eq!(
                turn.actions().iter().map(|a| a.id).collect::<Vec<_>>(),
                [3, 4]
            );
            let committed: Vec<_> = turn.actions().iter().map(|a| marker(a, legacy)).collect();
            for event in committed {
                assert_eq!(turn.observe(&event)?, Delivery::Consumed);
            }
            assert!(turn.actions().is_empty());
            assert_eq!(turn.observe(&raised("next", None))?, Delivery::PassThrough);
            turn.push(complete(
                OrchestrationStatus::Completed,
                output.as_deref().unwrap(),
            ))?;
            assert_eq!(turn.actions()[0].id, 5);
            assert_eq!(
                end(&turn.actions()[0], OrchestrationStatus::Completed)
                    .result
                    .as_deref(),
                Some("42")
            );
        }
    }
    Ok(())
}

#[test]
fn legacy_call_outcomes_restore_member_at_tail_and_confirm_unlocks() -> Result<()> {
    for failed in [false, true] {
        let mut turn = acquired(true, "section")?;
        turn.call("read", &EntityId::parse_python(A)?, "get", None)?;
        let sent = marker(&turn.actions()[0], true);
        turn.observe(&sent)?;
        let outcome = if failed {
            raised(
                "read",
                Some(r#"{"result":"42","exceptionType":"ValueError"}"#),
            )
        } else {
            reply("read", true)
        };
        assert_eq!(
            turn.observe(&outcome)?,
            Delivery::Reply {
                request_id: "read".into(),
                output: Some("42".into()),
                failed
            }
        );
        turn.exit()?;
        assert_eq!(targets(turn.actions()), [("section", B), ("section", A)]);
        for (id, target) in [(3, B), (4, A)] {
            let sent = record(
                id,
                Event::EventSent(EventSentEvent {
                    instance_id: target.into(),
                    ..Default::default()
                }),
            );
            assert_eq!(turn.observe(&sent)?, Delivery::Consumed);
        }
        assert!(turn.actions().is_empty() && turn.releases().is_empty());
        assert_eq!(turn.observe(&raised("next", None))?, Delivery::PassThrough);
        turn.push(complete(OrchestrationStatus::Completed, r#""done""#))?;
        let [last] = turn.actions() else {
            panic!("expected only completion")
        };
        assert_eq!(last.id, 5);
        assert_eq!(
            end(last, OrchestrationStatus::Completed).result.as_deref(),
            Some(r#""done""#)
        );
    }
    Ok(())
}

struct Broken(PayloadError);
impl PayloadPolicy for Broken {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
}
#[derive(Default)]
struct PythonStore(MemoryStore);
impl PayloadPolicy for PythonStore {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
    fn recognizes(&self, token: &str) -> bool {
        token.starts_with("memory://sha256/")
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        if self.recognizes(token) {
            Ok(())
        } else {
            Err(PayloadError::InvalidReference)
        }
    }
}
impl PayloadStore for PythonStore {
    fn upload(&self, bytes: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        self.0.upload(bytes, id)
    }
    fn download(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.0.download(token, limit)
    }
}
impl PayloadStore for Broken {
    fn upload(&self, _: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        Err(match &self.0 {
            PayloadError::Store(e) => PayloadError::Store(Arc::clone(e)),
            PayloadError::Cancelled(e) => PayloadError::Cancelled(Arc::clone(e)),
            _ => unreachable!(),
        })
    }
    fn download(&self, _: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
        unreachable!()
    }
}

struct Flow<F>(F);
impl<F: Fn(&mut Context<'_>) -> Result<Value>> Workflow for Flow<F> {
    const NAME: &'static str = "orchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["first", "second", "third", "expected"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        (self.0)(ctx)
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

#[tokio::test]
async fn transient_upload_errors_and_cancellation_allow_redelivery() -> Result<()> {
    let workflow = Flow(|_: &mut Context<'_>| Ok(json!("x".repeat(1024))));
    for error in [
        PayloadError::Store(Arc::new(std::io::Error::other("unavailable"))),
        PayloadError::Store(Arc::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "store error",
        ))),
        PayloadError::Cancelled(Arc::new(Exception::signal(Signal::Cancel, "cancelled"))),
    ] {
        let cancelled = matches!(error, PayloadError::Cancelled(_));
        let store = Broken(error);
        let codec = PayloadCodec::new(Some(&store), 100, 2048)?;
        let req = request(vec![], start());
        let mut sink = Sink::default();
        let result = dispatch(
            &mut sink,
            item(req.clone(), "token"),
            |req, log| replay_with_payloads(&workflow, req, &codec, || Ok(()), log).map(Some),
            || unreachable!(),
            |_, _| {},
        )
        .await;
        if cancelled {
            assert!(
                result
                    .unwrap_err()
                    .downcast_ref::<Exception>()
                    .unwrap()
                    .is_control()
            );
        } else {
            result?;
        }
        assert!(sink.completed.is_empty());
        assert_eq!(sink.abandoned, ["token"]);
        let working = PythonStore::default();
        let codec = PayloadCodec::new(Some(&working), 100, 2048)?;
        dispatch(
            &mut sink,
            item(req, "retry-token"),
            |req, log| replay_with_payloads(&workflow, req, &codec, || Ok(()), log).map(Some),
            || unreachable!(),
            |_, e| panic!("{e}"),
        )
        .await?;
        let [response] = sink.completed.as_mut_slice() else {
            panic!("expected one completion")
        };
        assert_eq!(response.completion_token, "retry-token");
        codec.hydrate(response)?;
        let done = end(&response.actions[0], OrchestrationStatus::Completed);
        assert_eq!(done.result, Some(large()));
        assert!(done.failure_details.is_none());
    }
    Ok(())
}

fn activity(ctx: &mut Context<'_>, name: &str) -> Result<Value> {
    let action = Action::ScheduleTask(ScheduleTaskAction {
        name: name.into(),
        ..Default::default()
    });
    Ok(ctx.python_call::<Value>(action, None, None, None)?.unwrap())
}
fn scheduled(id: i32, name: &str) -> HistoryEvent {
    record(
        id,
        Event::TaskScheduled(TaskScheduledEvent {
            name: name.into(),
            ..Default::default()
        }),
    )
}
fn finished(id: i32, result: &str) -> HistoryEvent {
    record(
        -1,
        Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(json!(result).to_string()),
        }),
    )
}

#[test]
fn replay_keeps_resources_open_through_new_history_and_closes_after_scheduling() -> Result<()> {
    let observed = RefCell::new(Vec::new());
    let mut old = start();
    old.extend([
        scheduled(1, "first"),
        finished(1, "first result"),
        scheduled(2, "second"),
    ]);
    let flow = Flow(|ctx: &mut Context<'_>| {
        for name in ["first", "second"] {
            let value = activity(ctx, name)?;
            observed.borrow_mut().push(value);
        }
        activity(ctx, "third")
    });
    let response = replay(
        &flow,
        request(old, vec![finished(2, "second result")]),
        || {
            observed.borrow_mut().push(json!("closed"));
            Ok(())
        },
        &mut |_, e| panic!("{e}"),
    )?;
    assert_eq!(
        observed.into_inner(),
        [
            json!("first result"),
            json!("second result"),
            json!("closed")
        ]
    );
    let [scheduled] = response.actions.as_slice() else {
        panic!("missing third activity")
    };
    assert_eq!(scheduled.id, 3);
    assert!(
        matches!(&scheduled.orchestrator_action_type,Some(Action::ScheduleTask(t)) if t.name=="third")
    );
    Ok(())
}

#[test]
fn close_runs_once_after_success_or_failure_with_or_without_a_wait() -> Result<()> {
    for suspend in [false, true] {
        for fail in [false, true] {
            let closed = Cell::new(0);
            let flow = Flow(|ctx: &mut Context<'_>| {
                if suspend {
                    ctx.wait_event("ready")?;
                }
                if fail {
                    bail!("orchestrator failed")
                }
                Ok(json!("done"))
            });
            let response = replay(
                &flow,
                request(start(), vec![raised("ready", None)]),
                || {
                    closed.set(closed.get() + 1);
                    Ok(())
                },
                &mut |_, e| panic!("{e}"),
            )?;
            assert_eq!(closed.get(), 1);
            let [last] = response.actions.as_slice() else {
                panic!("missing completion")
            };
            if fail {
                assert_eq!(
                    end(last, OrchestrationStatus::Failed)
                        .failure_details
                        .as_ref()
                        .unwrap()
                        .error_message,
                    "orchestrator failed"
                );
            } else {
                assert_eq!(
                    end(last, OrchestrationStatus::Completed).result.as_deref(),
                    Some(r#""done""#)
                );
            }
        }
    }
    Ok(())
}

#[test]
fn termination_and_continuation_close_the_suspended_episode() -> Result<()> {
    for terminate in [false, true] {
        let closed = Cell::new(0);
        let flow = Flow(|ctx: &mut Context<'_>| {
            if !terminate {
                ctx.continue_as_new(ContinueAsNew {
                    input: Some(json!("next")),
                    ..Default::default()
                })?;
            }
            ctx.wait_event("ready")
        });
        let events = if terminate {
            vec![record(-1, Event::ExecutionTerminated(Default::default()))]
        } else {
            vec![]
        };
        let result = replay(
            &flow,
            request(start(), events),
            || {
                closed.set(closed.get() + 1);
                Ok(())
            },
            &mut |_, e| panic!("{e}"),
        )?;
        assert_eq!(closed.get(), 1);
        let [action] = result.actions.as_slice() else {
            panic!("expected one action")
        };
        if terminate {
            end(action, OrchestrationStatus::Terminated);
        } else {
            assert_eq!(
                end(action, OrchestrationStatus::ContinuedAsNew)
                    .result
                    .as_deref(),
                Some(r#""next""#)
            );
        }
    }
    Ok(())
}

#[test]
fn cleanup_error_cannot_replace_a_determinism_failure() -> Result<()> {
    for fails in [false, true] {
        let closed = Cell::new(0);
        let mut logs = Vec::new();
        let flow = Flow(|ctx: &mut Context<'_>| activity(ctx, "expected"));
        let result = replay(
            &flow,
            request(start(), vec![scheduled(1, "wrong")]),
            || {
                closed.set(closed.get() + 1);
                if fails {
                    bail!("cleanup failed")
                }
                Ok(())
            },
            &mut |_, e| logs.push(e.to_string()),
        )?;
        assert_eq!(closed.get(), 1);
        assert_eq!(logs.len(), usize::from(fails));
        let [action] = result.actions.as_slice() else {
            panic!("expected failure")
        };
        let details = end(action, OrchestrationStatus::Failed)
            .failure_details
            .as_ref()
            .unwrap();
        assert!(details.error_type.contains("NonDeterminismError"));
        assert!(!details.error_message.contains("cleanup failed"));
    }
    Ok(())
}

#[test]
fn process_control_from_close_propagates_with_original_identity() {
    for signal in [Signal::Exit, Signal::Interrupt] {
        let original = Exception::signal(signal, "stop");
        let flow = Flow(|ctx: &mut Context<'_>| ctx.wait_event("ready"));
        let error = replay(
            &flow,
            request(vec![], start()),
            || Err(original.clone().into()),
            &mut |_, _| {},
        )
        .unwrap_err();
        assert!(error.downcast_ref::<Exception>().unwrap().same(&original));
    }
}

#[test]
fn timeout_keeps_the_historical_activity_sequence_and_pending_release() -> Result<()> {
    let mut turn = acquired(true, "section")?;
    turn.call("read", &EntityId::parse_python(A)?, "get", None)?;
    let call = marker(&turn.actions()[0], true);
    turn.observe(&call)?;
    assert_eq!(
        turn.observe(&raised("timeout", None))?,
        Delivery::PassThrough
    );
    turn.exit()?;
    turn.push(work(None))?;
    assert_eq!(targets(&turn.actions()[..1]), [("section", B)]);
    assert_eq!(turn.actions()[0].id, 3);
    assert_eq!(turn.actions()[1].id, 4);
    assert!(
        matches!(&turn.actions()[1].orchestrator_action_type,Some(Action::ScheduleTask(t)) if t.name=="after_timeout")
    );
    let pending = turn.releases();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].target_instance_id.as_deref(), Some(A));
    let unlock = record(
        3,
        Event::EventSent(EventSentEvent {
            instance_id: B.into(),
            ..Default::default()
        }),
    );
    turn.observe(&unlock)?;
    turn.observe(&scheduled(4, "after_timeout"))?;
    assert!(turn.actions().is_empty());
    let completed = finished(4, "done");
    assert_eq!(turn.observe(&completed)?, Delivery::PassThrough);
    let Some(Event::TaskCompleted(result)) = completed.event_type else {
        unreachable!()
    };
    turn.push(complete(
        OrchestrationStatus::Completed,
        result.result.as_deref().unwrap(),
    ))?;
    let [last] = turn.actions() else {
        panic!("unexpected actions")
    };
    assert_eq!(last.id, 5);
    assert_eq!(
        end(last, OrchestrationStatus::Completed).result.as_deref(),
        Some(r#""done""#)
    );
    Ok(())
}

#[test]
fn cleanup_cannot_replace_a_suspended_timer_or_status() -> Result<()> {
    let shared = RefCell::new(json!("waiting"));
    let flow = Flow(|ctx: &mut Context<'_>| {
        ctx.set_status(shared.borrow().clone());
        ctx.timer(Duration::from_secs(5))?;
        Ok(Value::Null)
    });
    let closed = Cell::new(0);
    let response = replay(
        &flow,
        request(vec![], start()),
        || {
            shared.replace(json!("cleanup"));
            closed.set(closed.get() + 1);
            Ok(())
        },
        &mut |_, e| panic!("{e}"),
    )?;
    assert_eq!(closed.get(), 1);
    assert_eq!(response.custom_status.as_deref(), Some(r#""waiting""#));
    let [timer] = response.actions.as_slice() else {
        panic!("missing pending timer")
    };
    assert_eq!(timer.id, 1);
    assert!(
        matches!(&timer.orchestrator_action_type,Some(Action::CreateTimer(t)) if t.fire_at==Some(prost_types::Timestamp{seconds:START+5,nanos:0}))
    );
    Ok(())
}

#[test]
fn stale_markers_cannot_reduce_release_obligations() -> Result<()> {
    let mut turn = acquired(false, "current")?;
    turn.call("real", &EntityId::parse_python(A)?, "get", None)?;
    let marker = marker(&turn.actions()[0], false);
    turn.observe(&marker)?;
    assert_eq!(turn.observe(&reply("stale", false))?, Delivery::PassThrough);
    assert_eq!(turn.available(), [B]);
    turn.exit()?;
    let wrong = record(
        3,
        Event::EntityUnlockSent(EntityUnlockSentEvent {
            critical_section_id: "previous".into(),
            parent_instance_id: Some("owner".into()),
            target_instance_id: Some(B.into()),
        }),
    );
    assert!(turn.observe(&wrong).is_err());
    assert_eq!(targets(turn.actions()), [("current", B)]);
    assert_eq!(turn.releases()[0].target_instance_id.as_deref(), Some(A));
    Ok(())
}

fn waiting(ctx: &mut Context<'_>) -> Result<Value> {
    ctx.set_status(json!("waiting"));
    ctx.timer(Duration::from_secs(5))?;
    Ok(Value::Null)
}
fn assert_suspended(response: &OrchestratorResponse) {
    assert_eq!(response.instance_id, "owner");
    assert_eq!(response.custom_status.as_deref(), Some(r#""waiting""#));
    let [timer] = response.actions.as_slice() else {
        panic!("missing timer")
    };
    assert_eq!(timer.id, 1);
    assert!(
        matches!(&timer.orchestrator_action_type,Some(Action::CreateTimer(t)) if t.fire_at==Some(prost_types::Timestamp{seconds:START+5,nanos:0}))
    );
}

#[test]
fn failed_close_identifies_the_workflow_and_preserves_the_timer() -> Result<()> {
    let mut logs = vec![];
    let result = replay_with_payloads(
        &Flow(waiting),
        request(vec![], start()),
        &PayloadCodec::disabled(),
        || bail!("cleanup failed"),
        &mut |message, error| logs.push((message.to_owned(), error.to_string())),
    )?;
    assert_suspended(&result);
    assert_eq!(
        logs,
        [(
            "owner: Failed to close orchestrator orchestrator generator.".to_owned(),
            "cleanup failed".to_owned()
        )]
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_during_teardown_leaves_the_dispatch_decision_intact() -> Result<()> {
    for worker in [false, true] {
        let (weak, close) = cancellable_close().await?;
        let mut logs = Vec::new();
        let mut log = |message: &str, error: &anyhow::Error| {
            assert!(error.downcast_ref::<Exception>().unwrap().is_control());
            logs.push(message.to_owned());
        };
        let req = request(vec![], start());
        let codec = PayloadCodec::disabled();
        let response = if worker {
            let mut sink = Sink::default();
            dispatch(
                &mut sink,
                item(req, "token"),
                |req, log| replay_with_payloads(&Flow(waiting), req, &codec, close, log).map(Some),
                || unreachable!(),
                &mut log,
            )
            .await?;
            assert!(sink.abandoned.is_empty());
            assert_eq!(sink.completed.len(), 1);
            let response = sink.completed.pop().unwrap();
            assert_eq!(response.completion_token, "token");
            response
        } else {
            replay_with_payloads(&Flow(waiting), req, &codec, close, &mut log)?
        };
        assert!(weak.upgrade().is_none());
        assert_suspended(&response);
        assert_eq!(
            logs,
            ["owner: Failed to close orchestrator orchestrator generator."]
        );
    }
    Ok(())
}

#[test]
fn lock_replay_rejects_out_of_order_grants_and_mismatched_activity_results() -> Result<()> {
    let mut turn = LockTurn::new("owner");
    turn.acquire("section", &pair()?)?;
    assert!(turn.observe(&grant("section", false)).is_err());
    let ack = marker(&turn.actions()[0], false);
    turn.observe(&ack)?;
    turn.observe(&grant("section", false))?;
    turn.exit()?;
    turn.push(work(None))?;
    assert!(turn.observe(&finished(4, "too early")).is_err());
    turn.observe(&scheduled(4, "after_timeout"))?;
    assert!(turn.observe(&finished(3, "wrong action")).is_err());
    assert_eq!(turn.observe(&finished(4, "ok"))?, Delivery::PassThrough);
    assert!(turn.observe(&finished(4, "duplicate")).is_err());
    Ok(())
}
async fn cancellable_close() -> Result<(std::sync::Weak<()>, impl FnOnce() -> Result<()>)> {
    let resource = Arc::new(());
    let weak = Arc::downgrade(&resource);
    let (ready, started) = tokio::sync::oneshot::channel::<tokio::task::AbortHandle>();
    let bridge = std::thread::spawn(move || -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread().build()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<tokio::task::AbortHandle>();
        let handle = rt.spawn(async move {
            let _resource = resource;
            ready.send(rx.await.unwrap()).unwrap();
            std::future::pending::<()>().await;
        });
        tx.send(handle.abort_handle()).unwrap();
        let error = rt.block_on(handle).unwrap_err();
        assert!(error.is_cancelled());
        Err(Exception::signal(Signal::Cancel, "cancelled").into())
    });
    let abort = started.await?;
    let close = move || {
        abort.abort();
        bridge.join().unwrap()
    };

    Ok((weak, close))
}

// The pinned test injects a version failure after dispatching a raised event.
// Report the same typed failure after the workflow has consumed the event.
fn late_version(ctx: &mut Context<'_>) -> Result<Value> {
    let advertised = ctx.wait_event("unrelated")?;
    if advertised != ctx.version().unwrap_or_default() {
        return Err(VersionFailure(TaskFailureDetails {
            error_type: "VersionMismatch".into(),
            error_message: "version failed".into(),
            ..Default::default()
        })
        .into());
    }
    Ok(json!("accepted"))
}
fn version_request() -> OrchestratorRequest {
    request(start(), vec![raised("unrelated", Some(r#""v2""#))])
}

#[test]
fn late_version_policy_preserves_original_rejection_or_failure_through_close() -> Result<()> {
    for fails in [false, true] {
        for strategy in [VersionStrategy::Fail, VersionStrategy::Reject] {
            let count = Cell::new(0);
            let mut diagnostics = vec![];
            let outcome = replay_versioned(
                &Flow(late_version),
                version_request(),
                strategy,
                || {
                    count.set(count.get() + 1);
                    if fails {
                        bail!("cleanup failed")
                    }
                    Ok(())
                },
                &mut |_, error| diagnostics.push(error.to_string()),
            )?;
            assert_eq!(count.get(), 1);
            assert_eq!(diagnostics.len(), usize::from(fails));
            if fails {
                assert_eq!(diagnostics, ["cleanup failed"]);
            }
            if strategy == VersionStrategy::Reject {
                assert!(outcome.is_none());
            } else {
                let response = outcome.unwrap();
                let [last] = response.actions.as_slice() else {
                    panic!("expected version failure")
                };
                assert_eq!(
                    end(last, OrchestrationStatus::Failed).failure_details,
                    Some(TaskFailureDetails {
                        error_type: "VersionMismatch".into(),
                        error_message: "version failed".into(),
                        ..Default::default()
                    })
                );
            }
        }
    }
    let application = Flow(|_: &mut Context<'_>| -> Result<Value> { bail!("version failed") });
    let result = replay_versioned(
        &application,
        version_request(),
        VersionStrategy::Reject,
        || Ok(()),
        &mut |_, _| unreachable!(),
    )?
    .unwrap();
    assert_eq!(
        end(&result.actions[0], OrchestrationStatus::Failed)
            .failure_details
            .as_ref()
            .unwrap()
            .error_message,
        "version failed"
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_teardown_preserves_explicit_abandonment_without_completion() -> Result<()> {
    for worker in [false, true] {
        let (weak, close) = cancellable_close().await?;
        let mut logs = Vec::new();
        let mut log = |message: &str, error: &anyhow::Error| {
            assert!(error.downcast_ref::<Exception>().unwrap().is_control());
            logs.push(message.to_owned());
        };
        if worker {
            let mut sink = Sink::default();
            dispatch(
                &mut sink,
                item(version_request(), "token"),
                |req, log| {
                    replay_versioned(
                        &Flow(late_version),
                        req,
                        VersionStrategy::Reject,
                        close,
                        log,
                    )
                },
                || unreachable!(),
                &mut log,
            )
            .await?;
            assert!(sink.completed.is_empty());
            assert_eq!(sink.abandoned, ["token"]);
        } else {
            assert!(
                replay_versioned(
                    &Flow(late_version),
                    version_request(),
                    VersionStrategy::Reject,
                    close,
                    &mut log
                )?
                .is_none()
            );
        }
        assert!(weak.upgrade().is_none());
        assert_eq!(
            logs,
            ["owner: Failed to close orchestrator orchestrator generator."]
        );
    }
    Ok(())
}
