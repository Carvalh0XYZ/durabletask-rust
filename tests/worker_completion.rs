use anyhow::Result;
use durabletask::{
    Context, Retry, Workflow,
    entity_dispatch::EntityRegistry,
    payload::{FileStore, MemoryStore, PayloadCodec, PayloadError},
    streamed_history::WorkerLimits,
    turn_history::{Limits, Turn},
    wire::{
        history_event::EventType as Event, operation_result::ResultType as Op,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Msg, *,
    },
    worker_completion::{Delivery, FilePayloads, Lease, activity, entity, orchestration, v2_batch},
};
use prost::Message;
use serde_json::{Value, json};
use std::{cell::Cell, fs, time::Duration};
use tonic::Code;

fn record(event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        timestamp: Some(prost_types::Timestamp {
            seconds: 1700000000,
            nanos: 0,
        }),
        event_type: Some(event),
    }
}
fn batch(count: usize, input: Option<String>) -> EntityRequest {
    EntityRequest {
        instance_id: "@counter@key".into(),
        entity_state: Some("7".into()),
        operation_requests: (0..count)
            .map(|i| {
                record(Event::EntityOperationSignaled(
                    EntityOperationSignaledEvent {
                        request_id: uuid::Uuid::from_u128(i as u128 + 1).to_string(),
                        operation: i.to_string(),
                        input: if i == 0 { input.clone() } else { None },
                        ..Default::default()
                    },
                ))
            })
            .collect(),
        ..Default::default()
    }
}
fn result(d: Delivery) -> EntityBatchResult {
    let Delivery::Entity(r) = d else {
        panic!("expected entity completion")
    };
    assert_eq!(r.completion_token, "token");
    r
}
fn permanent(f: &TaskFailureDetails) {
    assert_eq!(f.error_type, "LargePayloadPermanentFailure");
    assert!(f.is_non_retriable && f.inner_failure.is_none());
}
fn rejected(r: &EntityBatchResult, n: usize) -> Vec<&TaskFailureDetails> {
    assert_eq!(r.operation_infos.len(), n);
    assert_eq!(r.results.len(), n);
    assert!(r.actions.is_empty() && r.failure_details.is_none());
    r.results
        .iter()
        .enumerate()
        .map(|(i, op)| {
            assert_eq!(
                r.operation_infos[i].request_id,
                uuid::Uuid::from_u128(i as u128 + 1).to_string()
            );
            let Some(Op::Failure(f)) = &op.result_type else {
                panic!("operation committed")
            };
            f.failure_details.as_ref().unwrap()
        })
        .collect()
}
#[test]
fn reject_absent_v2_inputs() {
    assert!(
        v2_batch(None)
            .unwrap_err()
            .to_string()
            .contains("entity request must not be nil")
    );
    let mut request = batch(1, None);
    request.operation_requests.push(HistoryEvent::default());
    assert!(
        v2_batch(Some(request))
            .unwrap_err()
            .to_string()
            .contains("entity operation history event must not be nil")
    );
}

#[tokio::test]
async fn executor_cannot_commit_invalid_batches() {
    let codec = PayloadCodec::disabled();
    for (count, output, reason) in [
        (
            1,
            Some(EntityBatchResult::default()),
            "does not match operation count",
        ),
        (
            0,
            Some(EntityBatchResult {
                results: vec![OperationResult::default()],
                ..Default::default()
            }),
            "does not match operation count",
        ),
        (
            1,
            Some(EntityBatchResult {
                requires_state: true,
                ..Default::default()
            }),
            "V2 entity results cannot request state",
        ),
        (
            1,
            Some(EntityBatchResult {
                operation_infos: vec![OperationInfo::default()],
                ..Default::default()
            }),
            "must not set operation routing metadata",
        ),
        (
            1,
            Some(EntityBatchResult {
                failure_details: Some(TaskFailureDetails::default()),
                entity_state: Some("9".into()),
                ..Default::default()
            }),
            "must not contain partial effects",
        ),
        (0, None, "returned no result"),
        (0, None, "entity executor panicked"),
    ] {
        let r = result(
            entity(
                &codec,
                Some(batch(count, None)),
                "token".into(),
                65536,
                |_| {
                    if reason == "entity executor panicked" {
                        panic!("client 4711")
                    }
                    Ok(output)
                },
            )
            .await,
        );
        let message = r.failure_details.unwrap().error_message;
        assert!(message.contains(reason) && !message.contains("client 4711"));
        assert!(
            r.entity_state.is_none()
                && !r.requires_state
                && r.operation_infos.is_empty()
                && r.results.is_empty()
                && r.actions.is_empty()
        );
    }
}
fn missing() -> Result<Option<String>> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let mut input = Some(r#""large input""#.into());
    codec.externalize(&mut input, None)?;
    Ok(input)
}
#[tokio::test]
async fn rollback_preserves_application_error_and_routes() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    let mut registry = EntityRegistry::default();
    registry.register("counter", |ctx| {
        if ctx.operation() == "1" {
            anyhow::bail!("operation failed")
        }
        ctx.set_raw_state("x".repeat(64));
        Ok(Some(42))
    })?;
    let r = result(
        entity(&codec, Some(batch(3, None)), "token".into(), 65536, |req| {
            Ok(Some(registry.execute(req, String::new())?))
        })
        .await,
    );
    assert_eq!(r.entity_state.as_deref(), Some("7"));
    let failures = rejected(&r, 3);
    permanent(failures[0]);
    permanent(failures[2]);
    assert!(failures[0].error_message.contains("exceeds 32"));
    assert!(failures[1].error_message.contains("operation failed"));
    Ok(())
}
#[tokio::test]
async fn hydration_rejects_each_operation_within_budget() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
    for (count, budget) in [(3, 65536), (50, 5000)] {
        let r = result(
            entity(
                &codec,
                Some(batch(count, missing()?)),
                "token".into(),
                budget,
                |_| panic!("ran without input"),
            )
            .await,
        );
        assert!(r.encoded_len() <= budget);
        assert_eq!(r.entity_state.as_deref(), Some("7"));
        for details in rejected(&r, count) {
            if count == 3 {
                permanent(details)
            } else {
                assert_eq!(details.error_type, "EntityResultTooLarge");
                assert!(details.is_non_retriable)
            }
        }
        if count == 3 {
            for op in r.results {
                assert!(matches!(op.result_type,Some(Op::Failure(f)) if f.start_time_utc.is_some()))
            }
        }
    }
    Ok(())
}
#[tokio::test]
async fn compact_rollback_keeps_inline_or_referenced_checkpoint() -> Result<()> {
    let store = MemoryStore::default();
    for (threshold, size, stored) in [
        (32768, 81920, false),
        (32768, 81920, true),
        (65536, 65400, false),
    ] {
        let codec = PayloadCodec::new(Some(&store), threshold, 1 << 20)?;
        let mut request = batch(3, None);
        let original = "s".repeat(size);
        request.entity_state = Some(original.clone());
        if stored {
            codec.externalize(&mut request.entity_state, None)?
        }
        let before = request.entity_state.clone();
        let mut r = result(
            entity(&codec, Some(request), "token".into(), 65536, |req| {
                assert_eq!(req.entity_state.as_ref(), Some(&original));
                Ok(Some(EntityBatchResult {
                    results: vec![
                        OperationResult {
                            result_type: Some(Op::Failure(OperationResultFailure {
                                failure_details: Some(TaskFailureDetails {
                                    error_message: "e".repeat(65536),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }))
                        };
                        3
                    ],
                    ..Default::default()
                }))
            })
            .await,
        );
        assert!(r.encoded_len() <= 65536);
        if stored {
            assert_eq!(r.entity_state, before)
        }
        for f in rejected(&r, 3) {
            assert_eq!(f.error_type, "EntityResultTooLarge");
            assert!(f.is_non_retriable)
        }
        codec.hydrate(&mut r.entity_state)?;
        assert_eq!(r.entity_state, Some(original));
    }
    Ok(())
}

#[derive(Default)]
struct Echo(Cell<usize>);
impl Workflow for Echo {
    const NAME: &'static str = "echo";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &["copy"];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        ctx.activity(
            "copy",
            input,
            Retry {
                attempts: 1,
                delay: Duration::ZERO,
            },
        )
    }
    fn activity(&self, _: &str, _: i32, _: &str, input: Value) -> Result<Value> {
        self.0.set(self.0.get() + 1);
        if input == "fail" {
            anyhow::bail!("activity failed")
        }
        Ok(if input == "large-input" {
            json!("large-output")
        } else {
            json!("x".repeat(64))
        })
    }
}
fn task(input: Option<String>) -> ActivityRequest {
    ActivityRequest {
        name: "copy".into(),
        version: Some("v1".into()),
        task_id: 7,
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "i".into(),
            execution_id: None,
        }),
        input,
        ..Default::default()
    }
}
fn turn(input: Option<String>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "i".into(),
        new_events: vec![
            record(Event::OrchestratorStarted(OrchestratorStartedEvent {})),
            record(Event::ExecutionStarted(ExecutionStartedEvent {
                name: "echo".into(),
                version: Some("v1".into()),
                input,
                ..Default::default()
            })),
        ],
        ..Default::default()
    }
}
fn decision(d: Delivery) -> OrchestratorResponse {
    let Delivery::Orchestration(c) = d else {
        panic!("expected orchestration completion")
    };
    assert_eq!(c.dropped_unlocks, 0);
    assert_eq!(c.response.completion_token, "token");
    c.response
}
#[tokio::test]
async fn registered_payloads_round_trip_and_reject_oversized_output() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 2, 32)?;
    let mut subscription = GetWorkItemsRequest::default();
    codec.configure_worker(&mut subscription);
    assert!(
        subscription
            .capabilities
            .contains(&(WorkerCapability::LargePayloads as i32))
    );
    let mut req = task(Some(r#""large-input""#.into()));
    codec.externalize(&mut req, None)?;
    let flow = Echo::default();
    let Delivery::Activity(mut reply) =
        activity(&codec, &flow, req, "token".into(), WorkerLimits::default()).await
    else {
        panic!()
    };
    assert_ne!(reply.result.as_deref(), Some(r#""large-output""#));
    codec.hydrate(&mut reply)?;
    assert_eq!(reply.result.as_deref(), Some(r#""large-output""#));
    let Delivery::Activity(r) = activity(
        &codec,
        &flow,
        task(Some("7".into())),
        "token".into(),
        WorkerLimits::default(),
    )
    .await
    else {
        panic!()
    };
    assert_eq!(r.task_id, 7);
    assert_eq!(r.completion_token, "token");
    assert!(r.result.is_none());
    let f = r.failure_details.unwrap();
    permanent(&f);
    assert!(f.error_message.contains("exceeds 32"));
    assert_eq!(flow.0.get(), 2);
    Ok(())
}
#[tokio::test]
async fn partial_replay_keeps_parameters_token_and_processed_count() -> Result<()> {
    let codec = PayloadCodec::disabled();
    let mut req = turn(Some("7".into()));
    let params = OrchestratorEntityParameters {
        entity_message_reorder_window: Some(prost_types::Duration::default()),
    };
    req.entity_parameters = Some(params);
    for name in ["first", "second"] {
        req.new_events
            .push(record(Event::EventRaised(EventRaisedEvent {
                name: name.into(),
                input: Some("1".into()),
            })))
    }
    let r = decision(
        orchestration(
            &codec,
            req,
            "token".into(),
            WorkerLimits::default(),
            |request| {
                assert_eq!(request.entity_parameters, Some(params));
                Ok(Turn::new(
                    request,
                    Limits {
                        max_events_per_turn: 1,
                        ..Default::default()
                    },
                )
                .replay(&Echo::default())?
                .response)
            },
        )
        .await,
    );
    assert_eq!(r.num_events_processed, Some(1));
    assert_eq!(r.actions.len(), 1);
    assert!(matches!(
        r.actions[0].orchestrator_action_type,
        Some(Action::ScheduleTask(_))
    ));
    Ok(())
}
#[tokio::test]
async fn permanent_turn_fault_releases_only_live_locks() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    for (read, rewind) in [(true, false), (false, false), (true, true)] {
        let mut req = turn(if read { missing()? } else { Some("7".into()) });
        req.past_events = std::mem::take(&mut req.new_events);
        req.past_events.push(record(Event::EntityLockRequested(
            EntityLockRequestedEvent {
                critical_section_id: "section".into(),
                lock_set: vec!["@counter@key".into()],
                ..Default::default()
            },
        )));
        if rewind {
            req.past_events
                .push(record(Event::ExecutionCompleted(ExecutionCompletedEvent {
                    orchestration_status: OrchestrationStatus::Failed.into(),
                    ..Default::default()
                })));
            req.new_events.push(record(Event::ExecutionRewound(
                ExecutionRewoundEvent::default(),
            )))
        }
        let mut ran = false;
        let r = decision(
            orchestration(&codec, req, "token".into(), WorkerLimits::default(), |_| {
                ran = true;
                Ok(OrchestratorResponse {
                    custom_status: Some("status".into()),
                    actions: vec![
                        OrchestratorAction {
                            id: 3,
                            orchestrator_action_type: Some(Action::SendEntityMessage(
                                SendEntityMessageAction {
                                    entity_message_type: Some(Msg::EntityUnlockSent(
                                        EntityUnlockSentEvent {
                                            target_instance_id: Some("@other@key".into()),
                                            ..Default::default()
                                        },
                                    )),
                                },
                            )),
                        },
                        OrchestratorAction {
                            id: 4,
                            orchestrator_action_type: Some(Action::CompleteOrchestration(
                                CompleteOrchestrationAction {
                                    result: Some("x".repeat(64)),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                })
            })
            .await,
        );
        assert_eq!(ran, !read);
        assert!(r.custom_status.is_none());
        assert_eq!(
            r.actions.len(),
            if rewind {
                1
            } else if read {
                2
            } else {
                3
            }
        );
        if !read {
            assert_eq!(r.actions[0].id, 3)
        }
        if !rewind {
            let a = &r.actions[r.actions.len() - 2];
            assert_eq!(a.id, -1);
            let Some(Action::SendEntityMessage(m)) = &a.orchestrator_action_type else {
                panic!()
            };
            let Some(Msg::EntityUnlockSent(u)) = &m.entity_message_type else {
                panic!()
            };
            assert_eq!(u.critical_section_id, "section");
            assert_eq!(u.target_instance_id.as_deref(), Some("@counter@key"))
        }
        let Some(Action::CompleteOrchestration(end)) =
            &r.actions.last().unwrap().orchestrator_action_type
        else {
            panic!()
        };
        assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
        assert!(end.result.is_none());
        let f = end.failure_details.as_ref().unwrap();
        permanent(f);
        assert!(
            f.error_message
                .contains(if read { "reference" } else { "exceeds 32" })
        );
    }
    Ok(())
}

struct Directory(std::path::PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
#[tokio::test]
async fn damaged_and_cancelled_reads_never_enter_the_activity() -> Result<()> {
    let dir = Directory(std::env::temp_dir().join(uuid::Uuid::new_v4().to_string()));
    let files = FilePayloads::new(FileStore::new(&dir.0, 0)?);
    let codec = PayloadCodec::new(Some(&files), 1, 1024)?;
    let mut input = Some("77".to_string());
    codec.externalize_async(&mut input, None).await?;
    fs::write(fs::read_dir(&dir.0)?.next().unwrap()?.path(), b"88")?;
    let flow = Echo::default();
    let Delivery::Activity(r) = activity(
        &codec,
        &flow,
        task(input.clone()),
        "token".into(),
        WorkerLimits::default(),
    )
    .await
    else {
        panic!()
    };
    assert_eq!((r.task_id, r.completion_token.as_str()), (7, "token"));
    assert!(r.result.is_none());
    let f = r.failure_details.unwrap();
    permanent(&f);
    assert!(f.error_message.contains("SHA-256 mismatch"));
    files.cancel();
    let Delivery::Abandon(Lease::Activity(t), err) = activity(
        &codec,
        &flow,
        task(input.clone()),
        "token".into(),
        WorkerLimits::default(),
    )
    .await
    else {
        panic!()
    };
    assert_eq!(t, "token");
    assert!(matches!(
        err.downcast_ref::<PayloadError>(),
        Some(PayloadError::Cancelled(_))
    ));
    let Delivery::Abandon(Lease::Entity(t), err) = entity(
        &codec,
        Some(batch(1, input)),
        "token".into(),
        65536,
        |_| panic!(),
    )
    .await
    else {
        panic!()
    };
    assert_eq!(t, "token");
    assert!(matches!(
        err.downcast_ref::<PayloadError>(),
        Some(PayloadError::Cancelled(_))
    ));
    assert_eq!(flow.0.get(), 0);
    Ok(())
}
#[tokio::test]
async fn unavailable_storage_separates_retryable_batch_from_abandonment() -> Result<()> {
    let dir = Directory(std::env::temp_dir().join(uuid::Uuid::new_v4().to_string()));
    let files = FilePayloads::new(FileStore::new(&dir.0, 0)?);
    let codec = PayloadCodec::new(Some(&files), 8, 1024)?;
    let mut reference = Some(r#""large-input""#.to_string());
    codec.externalize_async(&mut reference, None).await?;
    fs::remove_dir_all(&dir.0)?;
    let flow = Echo::default();
    for read in [true, false] {
        let input = if read {
            reference.clone()
        } else {
            Some("7".into())
        };
        let Delivery::Abandon(Lease::Activity(t), e) = activity(
            &codec,
            &flow,
            task(input.clone()),
            "token".into(),
            WorkerLimits::default(),
        )
        .await
        else {
            panic!()
        };
        assert_eq!(t, "token");
        assert!(matches!(
            e.downcast_ref::<PayloadError>(),
            Some(PayloadError::Store(_))
        ));
        let mut ran = false;
        let Delivery::Abandon(Lease::Orchestration(t), e) = orchestration(
            &codec,
            turn(input.clone()),
            "token".into(),
            WorkerLimits::default(),
            |_| {
                ran = true;
                Ok(OrchestratorResponse {
                    custom_status: Some("x".repeat(64)),
                    ..Default::default()
                })
            },
        )
        .await
        else {
            panic!()
        };
        assert_eq!(t, "token");
        assert_eq!(ran, !read);
        assert!(matches!(
            e.downcast_ref::<PayloadError>(),
            Some(PayloadError::Store(_))
        ));
        let d = entity(
            &codec,
            Some(batch(usize::from(read), input)),
            "token".into(),
            65536,
            |_| {
                assert!(!read);
                Ok(Some(EntityBatchResult {
                    entity_state: Some("x".repeat(64)),
                    ..Default::default()
                }))
            },
        )
        .await;
        let Delivery::Entity(r) = &d else { panic!() };
        assert_eq!(r.completion_token, "token");
        assert!(r.entity_state.is_none() && r.operation_infos.is_empty() && r.results.is_empty());
        let f = r.failure_details.as_ref().unwrap();
        assert!(!f.is_non_retriable);
        assert!(f.error_message.contains(if read {
            "hydrate failed"
        } else {
            "externalize failed"
        }));
        assert_eq!(
            d.completion_lease()
                .unwrap()
                .fallback(Code::InvalidArgument),
            Some(Lease::Entity("token".into()))
        );
        assert_eq!(d.completion_lease().unwrap().fallback(Code::NotFound), None);
    }
    assert_eq!(flow.0.get(), 1);
    Ok(())
}

struct Unserializable;
impl serde::Serialize for Unserializable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        panic!("result finalization")
    }
}
#[tokio::test]
async fn finalization_panic_does_not_stop_following_decision() -> Result<()> {
    let codec = PayloadCodec::disabled();
    for failing in [true, false] {
        let r = decision(
            orchestration(
                &codec,
                turn(None),
                "token".into(),
                WorkerLimits::default(),
                |_| {
                    let value = if failing {
                        serde_json::to_string(&Unserializable)?
                    } else {
                        serde_json::to_string("done")?
                    };
                    Ok(OrchestratorResponse {
                        actions: vec![OrchestratorAction {
                            id: 1,
                            orchestrator_action_type: Some(Action::CompleteOrchestration(
                                CompleteOrchestrationAction {
                                    orchestration_status: OrchestrationStatus::Completed.into(),
                                    result: Some(value),
                                    ..Default::default()
                                },
                            )),
                        }],
                        ..Default::default()
                    })
                },
            )
            .await,
        );
        assert_eq!(r.actions.len(), 1);
        let Some(Action::CompleteOrchestration(end)) = &r.actions[0].orchestrator_action_type
        else {
            panic!()
        };
        if failing {
            assert_eq!(
                end.failure_details.as_ref().unwrap().error_type,
                "OrchestratorPanic"
            );
            assert!(end.result.is_none())
        } else {
            assert_eq!(
                end.orchestration_status,
                OrchestrationStatus::Completed as i32
            );
            assert_eq!(end.result.as_deref(), Some(r#""done""#))
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_panicked_turn_ends_only_when_all_its_locks_are_released() -> Result<()> {
    let codec = PayloadCodec::disabled();
    let limits = WorkerLimits::default().with_completion_bytes(65_536)?;
    for (entities, ends) in [(2, true), (2000, false)] {
        let mut request = turn(None);
        let lock = EntityLockRequestedEvent {
            critical_section_id: "section".into(),
            lock_set: (0..entities).map(|i| format!("@stock@{i}")).collect(),
            ..Default::default()
        };
        request
            .new_events
            .push(record(Event::EntityLockRequested(lock)));
        let result = orchestration(&codec, request, "token".into(), limits, |_| {
            panic!("client 4711")
        })
        .await;
        if ends {
            let reply = decision(result);
            assert_eq!(reply.actions.len(), entities + 1);
            let Some(Action::CompleteOrchestration(end)) =
                &reply.actions[entities].orchestrator_action_type
            else {
                panic!("missing failure")
            };
            let details = end.failure_details.as_ref().unwrap();
            assert_eq!(details.error_message, "orchestration executor panicked");
        } else {
            // A rejected panic must release the lease with a delay, without sending a partial failure.
            use durabletask::{
                worker_filters::Settlement as Rpc,
                worker_options::{Registry, WorkerOptions},
            };
            let mut delays = Vec::new();
            let mut released = Vec::new();
            result
                .send_with(
                    &WorkerOptions::default().prepare(Registry::default())?,
                    async |rpc| {
                        let Rpc::Abandon(item) = rpc else {
                            panic!("a held lock was lost")
                        };
                        released.push(item.completion_token);
                        Ok(())
                    },
                    async |delay| delays.push(delay),
                )
                .await?;
            assert_eq!(released, ["token"]);
            assert_eq!(delays, [Duration::from_secs(1)]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_lock_request_behind_a_reference_is_released_when_the_turn_fails() -> Result<()> {
    const SECTION: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b021";
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
    let external = |value: Value| -> Result<Option<String>> {
        let mut input = Some(value.to_string());
        codec.externalize(&mut input, None)?;
        assert_ne!(input, Some(value.to_string()));
        Ok(input)
    };
    let marker = json!({"id":SECTION,"lockset":["@stock@a", "@stock@b"]});
    // A panic, or a workflow input that is lost before the lock request is loaded.
    for damaged in [false, true] {
        let input = if damaged {
            Some("durabletask-payload:v1:lost".into())
        } else {
            external(json!("a large workflow input"))?
        };
        let mut request = turn(input);
        request.past_events = std::mem::take(&mut request.new_events);
        request
            .past_events
            .push(record(Event::EventSent(EventSentEvent {
                instance_id: "@stock@a".into(),
                name: "op".into(),
                input: external(marker.clone())?,
            })));
        let result = orchestration(
            &codec,
            request,
            "token".into(),
            WorkerLimits::default(),
            |_| panic!("client 4711"),
        )
        .await;
        let reply = decision(result);
        let released = reply.actions.iter().filter_map(|action| {
            let Some(Action::SendEntityMessage(send)) = &action.orchestrator_action_type else {
                return None;
            };
            let Some(Msg::EntityUnlockSent(unlock)) = &send.entity_message_type else {
                return None;
            };
            assert_eq!(unlock.critical_section_id, SECTION);
            unlock.target_instance_id.as_deref()
        });
        assert_eq!(released.collect::<Vec<_>>(), ["@stock@a", "@stock@b"]);
        let Some(Action::CompleteOrchestration(end)) =
            &reply.actions.last().unwrap().orchestrator_action_type
        else {
            panic!("missing failure")
        };
        let details = end.failure_details.as_ref().unwrap();
        if damaged {
            permanent(details);
        } else {
            assert_eq!(details.error_message, "orchestration executor panicked");
        }
    }
    Ok(())
}

// Two legacy markers for one entity, in each order and each kind of storage. An unlock for
// each marker that can be a lock, and one reported omission for each that cannot be read.
#[tokio::test]
async fn legacy_markers_are_released_or_reported_for_each_kind_of_storage() -> Result<()> {
    const IDS: [&str; 2] = [
        "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b041",
        "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b042",
    ];
    #[derive(Clone, Copy, Debug)]
    enum Kind {
        Call,
        // A lock request or a call. The marker does not tell.
        Bare,
        LockSet,
    }
    #[derive(Clone, Copy, Debug)]
    enum Storage {
        Inline,
        Reference,
        Lost,
    }
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
    let mut cases = vec![];
    for kind in [Kind::Call, Kind::Bare, Kind::LockSet] {
        for storage in [Storage::Inline, Storage::Reference, Storage::Lost] {
            cases.push((kind, storage));
        }
    }
    let mut wrong = vec![];
    for first in &cases {
        for second in &cases {
            let mut request = turn(None);
            let mut held = vec![];
            let mut lost = 0;
            for (id, &(kind, storage)) in IDS.into_iter().zip([first, second]) {
                let body = match kind {
                    Kind::Call => json!({"id":id,"op":"get"}),
                    Kind::Bare => json!({"id":id}),
                    Kind::LockSet => json!({"id":id,"lockset":["@stock@a", "@stock@b"]}),
                };
                let mut input = Some(body.to_string());
                match storage {
                    Storage::Inline => {}
                    Storage::Reference => codec.externalize(&mut input, None)?,
                    Storage::Lost => input = Some("durabletask-payload:v1:lost".into()),
                }
                request
                    .new_events
                    .push(record(Event::EventSent(EventSentEvent {
                        instance_id: "@stock@a".into(),
                        name: "op".into(),
                        input,
                    })));
                let members: &[&str] = match (storage, kind) {
                    (Storage::Lost, _) => {
                        lost += 1;
                        &[]
                    }
                    (_, Kind::Call) => &[],
                    (_, Kind::Bare) => &["@stock@a"],
                    (_, Kind::LockSet) => &["@stock@a", "@stock@b"],
                };
                held.extend(
                    members
                        .iter()
                        .map(|entity| (id.to_owned(), (*entity).to_owned())),
                );
            }
            let limits = WorkerLimits::default();
            let result = orchestration(&codec, request, "token".into(), limits, |_| {
                panic!("client 4711")
            })
            .await;
            let Delivery::Orchestration(completion) = result else {
                panic!("the turn was given back")
            };
            let released: Vec<_> = completion
                .response
                .actions
                .iter()
                .filter_map(|action| {
                    let Some(Action::SendEntityMessage(send)) = &action.orchestrator_action_type
                    else {
                        return None;
                    };
                    let Some(Msg::EntityUnlockSent(unlock)) = &send.entity_message_type else {
                        return None;
                    };
                    let target = unlock.target_instance_id.clone().unwrap();
                    Some((unlock.critical_section_id.clone(), target))
                })
                .collect();
            if (&released, completion.dropped_unlocks) != (&held, lost) {
                wrong.push(format!(
                    "{first:?} then {second:?}: {} of {} unlocks, {} of {lost} reported",
                    released.len(),
                    held.len(),
                    completion.dropped_unlocks
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[tokio::test]
async fn activity_error_provider_panic_is_local_to_one_delivery() {
    let flow = Echo::default();
    let codec = PayloadCodec::disabled();
    let mut calls = 0;
    for failing in [true, false] {
        let input = if failing {
            r#""fail""#
        } else {
            r#""large-input""#
        };
        let Delivery::Activity(r) = durabletask::worker_completion::activity_with_provider(
            &codec,
            &flow,
            task(Some(input.into())),
            if failing { "bad" } else { "good" }.into(),
            WorkerLimits::default(),
            |_| {
                calls += 1;
                panic!("client 4711")
            },
        )
        .await
        else {
            panic!()
        };
        if failing {
            assert_eq!(r.completion_token, "bad");
            let f = r.failure_details.unwrap();
            assert_eq!(f.error_type, "TaskActivityPanic");
            assert_eq!(f.error_message, "activity executor panicked")
        } else {
            assert_eq!(r.completion_token, "good");
            assert!(r.failure_details.is_none());
            assert_eq!(r.result.as_deref(), Some(r#""large-output""#))
        }
    }
    assert_eq!(calls, 1)
}

#[tokio::test]
async fn framework_failure_rolls_back_mixed_routes_only_when_oversized() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 32768, 1 << 20)?;
    let mut req = batch(3, None);
    req.operation_requests[1] = record(Event::EntityOperationCalled(EntityOperationCalledEvent {
        request_id: uuid::Uuid::from_u128(2).to_string(),
        operation: "read".into(),
        parent_instance_id: Some("caller".into()),
        parent_execution_id: Some("run".into()),
        ..Default::default()
    }));

    let (_, routes) = req.clone().into_batch()?;
    for (oversized, size) in [(false, 65400), (true, 65400), (true, 40000)] {
        req.entity_state = Some("s".repeat(size));
        let mut r = result(
            entity(&codec, Some(req.clone()), "token".into(), 65536, |_| {
                Ok(Some(EntityBatchResult {
                    failure_details: Some(TaskFailureDetails {
                        error_message: if oversized {
                            "e".repeat(65536)
                        } else {
                            "retry".into()
                        },
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
            })
            .await,
        );
        assert!(r.encoded_len() <= 65536);
        if oversized {
            assert_eq!(r.operation_infos, routes);
            for f in rejected(&r, 3) {
                assert!(f.is_non_retriable);
                assert_eq!(f.error_type, "EntityResultTooLarge")
            }
            if size == 40000 {
                assert_eq!(r.entity_state, req.entity_state);
            }
            codec.hydrate(&mut r.entity_state)?;
            assert_eq!(r.entity_state, req.entity_state);
        } else {
            assert_eq!(r.failure_details.unwrap().error_message, "retry");
            assert!(
                r.operation_infos.is_empty() && r.results.is_empty() && r.entity_state.is_none()
            );
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stalled_completion_and_release_each_use_the_subscription_budget() -> Result<()> {
    use durabletask::{
        worker_filters::Settlement as Rpc,
        worker_options::{Registry, WorkerOptions},
    };
    let sub = WorkerOptions {
        rpc_ns: 1_000_000,
        retry_attempts: 3,
        retry_ns: (10_000_000, 20_000_000),
        ..Default::default()
    }
    .prepare(Registry::default())?;
    let d = Delivery::Entity(EntityBatchResult {
        completion_token: "original".into(),
        ..Default::default()
    });
    let mut attempts = Vec::new();
    let mut delays = Vec::new();
    let error = d
        .send_with(
            &sub,
            async |rpc| {
                match rpc {
                    Rpc::Entity(r) => attempts.push(("complete", r.completion_token)),
                    Rpc::Abandon(item) => {
                        assert!(matches!(
                            item.request,
                            Some(work_item::Request::EntityRequestV2(_))
                        ));
                        attempts.push(("abandon", item.completion_token))
                    }
                    _ => panic!("wrong route"),
                }
                std::future::pending::<Result<()>>().await
            },
            async |delay| delays.push(delay),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        attempts,
        [
            "complete", "complete", "complete", "abandon", "abandon", "abandon"
        ]
        .map(|kind| (kind, "original".to_owned()))
    );
    assert_eq!(delays, [10, 20, 10, 20].map(Duration::from_millis));
    Ok(())
}
