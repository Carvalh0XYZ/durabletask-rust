//! Offline Go worker contracts. The stream owns a one-shot sender. Dropping it
//! closes the receiver, which lets the caller observe the actual lease boundary.
use anyhow::{Result, anyhow};
use durabletask::{
    ClientError, HistoryQuery, OrchestrationQuery, VersionMatch,
    streamed_history::{HistoryStream, WorkerLimits},
    wire::{work_item::Request, *},
    worker_completion::{Delivery, Lease, PublicStoreFailure, Settlement},
    worker_drain::WorkerExit,
    worker_filters::{Mismatch, Settlement as Rpc, TaskVersions},
    worker_options::{Registry, WorkerOptions},
    worker_sessions::*,
};
use std::{future::pending, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

fn sessions(limit: i64) -> Result<WorkerSessions> {
    let subscription = WorkerOptions {
        activities: limit,
        orchestrations: 1,
        entities: 1,
        retry_attempts: 1,
        reconnect_ns: (1_000_000, 10_000_000),
        ..Default::default()
    }
    .prepare(Registry::default())?;
    Ok(WorkerSessions::new(subscription))
}
fn item(token: &str) -> WorkItem {
    let request = match token {
        "ping" => Request::HealthPing(Default::default()),
        "orch" => Request::OrchestratorRequest(OrchestratorRequest {
            instance_id: "flow".into(),
            ..Default::default()
        }),
        "entity" => Request::EntityRequestV2(EntityRequest {
            instance_id: "@counter@one".into(),
            ..Default::default()
        }),
        _ => Request::ActivityRequest(ActivityRequest {
            name: "echo".into(),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "flow".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    WorkItem {
        completion_token: token.into(),
        request: Some(request),
    }
}
type Input = Result<Option<WorkItem>>;
struct Stream {
    rx: mpsc::UnboundedReceiver<Input>,
    _lease: oneshot::Sender<()>,
}
fn stream() -> (mpsc::UnboundedSender<Input>, Stream, oneshot::Receiver<()>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (owner, closed) = oneshot::channel();
    (tx, Stream { rx, _lease: owner }, closed)
}
async fn receive(stream: &mut Stream) -> Input {
    stream.rx.recv().await.unwrap_or(Ok(None))
}
type Ack = oneshot::Sender<Result<Settlement>>;
type PendingAck = std::pin::Pin<Box<dyn Future<Output = Result<Settlement>> + Send>>;
type Calls = mpsc::UnboundedReceiver<(Job, Ack)>;
fn dispatch() -> (impl FnMut(Job) -> PendingAck, Calls) {
    let (tx, rx) = mpsc::unbounded_channel();
    let start = move |job: Job| -> PendingAck {
        let (ack, result) = oneshot::channel();
        assert!(tx.send((job, ack)).is_ok());
        Box::pin(async move { result.await? })
    };
    (start, rx)
}
async fn started(calls: &mut Calls, token: &str) -> Ack {
    let (Job::Execute(work), ack) = calls.recv().await.unwrap() else {
        panic!("unexpected abandonment")
    };
    assert_eq!(work.completion_token, token);
    ack
}
fn complete(ack: Ack) {
    ack.send(Ok(Settlement::Completed)).unwrap();
}
fn enqueue(tx: &mpsc::UnboundedSender<Input>, tokens: &[&str]) {
    for token in tokens {
        tx.send(Ok(Some(item(token)))).unwrap();
    }
}

#[tokio::test]
async fn saturated_activity_lane_keeps_fifo_and_allows_other_kinds() -> Result<()> {
    for limit in [1, 2] {
        let mut sessions = sessions(limit)?;
        let (run, handle) = sessions.begin();
        let (tx, stream, _closed) = stream();
        let (start, mut calls) = dispatch();
        let owner = run.drive(async { Ok(stream) }, receive, start, pending());
        let controller = async move {
            enqueue(&tx, &["a1"]);
            let first = started(&mut calls, "a1").await;
            let second = if limit == 2 {
                enqueue(&tx, &["a2"]);
                Some(started(&mut calls, "a2").await)
            } else {
                None
            };
            enqueue(&tx, &["a3", "orch", "entity"]);
            complete(started(&mut calls, "orch").await);
            complete(started(&mut calls, "entity").await);
            enqueue(&tx, &["a4", "ping"]);
            assert!(calls.try_recv().is_err());
            if let Some(second) = second {
                complete(second);
                let third = started(&mut calls, "a3").await;
                assert!(calls.try_recv().is_err());
                complete(first);
                complete(started(&mut calls, "a4").await);
                complete(third);
            } else {
                complete(first);
                let third = started(&mut calls, "a3").await;
                assert!(calls.try_recv().is_err());
                complete(third);
                complete(started(&mut calls, "a4").await);
            }
            assert_eq!(handle.shutdown().await, WorkerExit::Drained);
        };
        let (report, ()) = tokio::join!(owner, controller);
        let report = report?;
        assert_eq!(report.completed, limit as usize + 4);
        assert_eq!(report.abandoned, 0);
    }
    Ok(())
}

#[tokio::test]
async fn stop_drains_registered_queue_and_preserves_the_stream_until_release() -> Result<()> {
    for context in [false, true] {
        let mut sessions = sessions(1)?;
        let (run, handle) = sessions.begin();
        let (tx, stream, mut closed) = stream();
        let (cancel, stop) = oneshot::channel::<()>();
        let (start, mut calls) = dispatch();
        let owner = run.drive(async { Ok(stream) }, receive, start, async {
            let _ = stop.await;
        });
        let controller = async move {
            enqueue(&tx, &["accepted", "rejected", "orch"]);
            let running = started(&mut calls, "accepted").await;
            // The orchestration is a barrier after registration of the queued activity.
            complete(started(&mut calls, "orch").await);
            if context {
                cancel.send(()).unwrap();
            } else {
                handle.stop();
            }
            let (Job::Abandon(Lease::Activity(token)), ack) = calls.recv().await.unwrap() else {
                panic!("expected activity release")
            };
            assert_eq!(token, "rejected");
            complete(running);
            enqueue(&tx, &["late"]);
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            ack.send(Ok(Settlement::Abandoned(anyhow!("stopped"))))
                .unwrap();
            assert_eq!(handle.wait().await, WorkerExit::Drained);
            assert!(closed.await.is_err());
            assert!(calls.recv().await.is_none());
        };
        let (report, ()) = tokio::join!(owner, controller);
        let report = report?;
        assert_eq!((report.completed, report.abandoned), (2, 1));
    }
    Ok(())
}

#[tokio::test]
async fn stop_inside_receive_returns_registered_lease_even_with_a_free_slot() -> Result<()> {
    for token in ["accepted", "entity"] {
        let mut sessions = sessions(1)?;
        let (run, handle) = sessions.begin();
        let (_tx, stream, mut closed) = stream();
        let (start, mut calls) = dispatch();
        let owner = run.drive(
            async { Ok(stream) },
            async |_: &mut Stream| {
                handle.stop();
                Ok(Some(item(token)))
            },
            start,
            pending(),
        );
        let controller = async {
            let (Job::Abandon(lease), ack) = calls.recv().await.unwrap() else {
                panic!("executed after stop")
            };
            let expected = if token == "entity" {
                Lease::Entity(token.into())
            } else {
                Lease::Activity(token.into())
            };
            assert_eq!(lease, expected);
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            let result = Delivery::Abandon(lease, anyhow!("intake closed"))
                .send_with(
                    &WorkerOptions::default()
                        .prepare(Registry::default())
                        .unwrap(),
                    async |rpc| {
                        let Rpc::Abandon(work) = rpc else {
                            panic!("unexpected completion")
                        };
                        assert_eq!(work.completion_token, token);
                        assert_eq!(
                            matches!(work.request, Some(Request::EntityRequestV2(_))),
                            token == "entity"
                        );
                        Ok(())
                    },
                    async |_| panic!("unexpected retry"),
                )
                .await;
            ack.send(result).unwrap();
            assert!(closed.await.is_err());
        };
        let (report, ()) = tokio::join!(owner, controller);
        assert_eq!(report?.abandoned, 1);
    }
    Ok(())
}

#[tokio::test]
async fn stream_retirement_fences_queued_deliveries_and_late_failures() -> Result<()> {
    for error in [false, true] {
        let mut sessions = sessions(2)?.recover_unconfirmed(true);
        let (run, _handle) = sessions.begin();
        let recovery = run.recovery_started();
        let (tx, stream, closed) = stream();
        let (start, mut calls) = dispatch();
        enqueue(&tx, &["a1", "a2", "a3", "a4"]);
        let owner = run.drive(async { Ok(stream) }, receive, start, pending());
        let controller = async move {
            let first = started(&mut calls, "a1").await;
            let second = started(&mut calls, "a2").await;
            tx.send(if error {
                Err(Status::unavailable("broken intake").into())
            } else {
                Ok(None)
            })
            .unwrap();
            assert!(closed.await.is_err());
            complete(first);
            if error {
                second
                    .send(Err(Status::unavailable("late").into()))
                    .unwrap();
            } else {
                complete(second);
            }
            assert!(calls.recv().await.is_none());
            assert!(!*recovery.borrow());
        };
        let (report, ()) = tokio::join!(owner, controller);
        if error {
            assert_eq!(
                report
                    .unwrap_err()
                    .downcast_ref::<Status>()
                    .unwrap()
                    .message(),
                "broken intake"
            );
        } else {
            let report = report?;
            assert_eq!(
                (report.completed, report.discarded, report.abandoned),
                (2, 2, 0)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn stop_interrupts_pending_open_and_rejects_a_racing_success() -> Result<()> {
    for mode in 0..3 {
        let mut sessions = sessions(1)?;
        let (run, handle) = sessions.begin();
        let (tx, stream, closed) = stream();
        enqueue(&tx, &["late"]);
        let (entered, opening) = oneshot::channel();
        let (cancel, stop) = oneshot::channel::<()>();
        let control = handle.clone();
        let open = async move {
            entered.send(()).unwrap();
            if mode == 2 {
                control.stop();
            } else {
                pending::<()>().await;
            }
            Ok(stream)
        };
        let (start, mut calls) = dispatch();
        let owner = run.drive(open, receive, start, async {
            let _ = stop.await;
        });
        let controller = async move {
            opening.await.unwrap();
            match mode {
                0 => {
                    cancel.send(()).unwrap();
                }
                1 => {
                    handle.shutdown().await;
                }
                _ => {}
            }
            assert!(closed.await.is_err());
            assert!(calls.recv().await.is_none());
        };
        let (result, ()) = tokio::join!(owner, controller);
        assert!(result.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn recovery_is_opt_in_and_only_confirmed_settlement_resets_backoff() -> Result<()> {
    for lost in [false, true] {
        let mut sessions = sessions(1)?;
        if lost {
            sessions = sessions.recover_unconfirmed(false);
        }
        let (run, handle) = sessions.begin();
        let (tx, stream, _closed) = stream();
        let (start, mut calls) = dispatch();
        let owner = run.drive(async { Ok(stream) }, receive, start, pending());
        let controller = async move {
            enqueue(&tx, &["failed", "next"]);
            let first = started(&mut calls, "failed").await;
            let mut abandons = 0;
            let policy = WorkerOptions {
                retry_attempts: 1,
                ..Default::default()
            }
            .prepare(Registry::default())
            .unwrap();
            let result = Delivery::Activity(ActivityResponse {
                completion_token: "failed".into(),
                ..Default::default()
            })
            .send_with(
                &policy,
                async |rpc| match rpc {
                    Rpc::Activity(_) => Err(Status::invalid_argument("completion rejected").into()),
                    Rpc::Abandon(work) => {
                        assert_eq!(work.completion_token, "failed");
                        abandons += 1;
                        let status = if lost {
                            Status::not_found("lost")
                        } else {
                            Status::unavailable("unconfirmed")
                        };
                        Err(status.into())
                    }
                    _ => panic!("wrong settlement route"),
                },
                async |_| panic!("unexpected retry"),
            )
            .await;
            assert_eq!(abandons, 1);
            first.send(result).unwrap();
            complete(started(&mut calls, "next").await);
            handle.stop();
        };
        let (report, ()) = tokio::join!(owner, controller);
        let report = report?;
        assert_eq!(report.completed, 1);
        assert_eq!(report.lost, usize::from(lost));
        assert_eq!(report.unconfirmed, usize::from(!lost));
        assert_eq!(report.reconnect_after, None);
    }
    let mut sessions = sessions(1)?.recover_unconfirmed(true);
    for (confirmed, delay) in [(false, 1), (false, 2), (true, 1)] {
        let (run, _handle) = sessions.begin();
        let (tx, stream, _closed) = stream();
        let (start, mut calls) = dispatch();
        enqueue(&tx, &["ping"]);
        if confirmed {
            enqueue(&tx, &["confirmed"]);
        }
        enqueue(&tx, &["failed"]);
        let owner = run.drive(async { Ok(stream) }, receive, start, pending());
        let controller = async move {
            if confirmed {
                started(&mut calls, "confirmed")
                    .await
                    .send(Ok(Settlement::Abandoned(anyhow!("confirmed"))))
                    .unwrap();
            }
            started(&mut calls, "failed")
                .await
                .send(Err(Status::unavailable("unconfirmed").into()))
                .unwrap();
            assert!(calls.recv().await.is_none());
            drop(tx);
        };
        let (report, ()) = tokio::join!(owner, controller);
        assert_eq!(report?.reconnect_after, Some(Duration::from_millis(delay)));
    }
    Ok(())
}

#[tokio::test]
async fn failed_receive_ends_recovery_while_a_handler_is_still_running() -> Result<()> {
    let mut sessions = sessions(2)?.recover_unconfirmed(true);
    let (run, _handle) = sessions.begin();
    let mut recovery = run.recovery_started();
    let (tx, stream, closed) = stream();
    enqueue(&tx, &["active", "failed", "queued"]);
    let (start, mut calls) = dispatch();
    let owner = run.drive(async { Ok(stream) }, receive, start, pending());
    let controller = async move {
        let active = started(&mut calls, "active").await;
        started(&mut calls, "failed")
            .await
            .send(Err(anyhow!("unconfirmed")))
            .unwrap();
        recovery.changed().await.unwrap();
        assert!(*recovery.borrow());
        tx.send(Ok(None)).unwrap();
        assert!(closed.await.is_err());
        complete(active);
        assert!(calls.recv().await.is_none());
    };
    let (report, ()) = tokio::join!(owner, controller);
    let report = report?;
    assert_eq!(report.reconnect_after, None);
    assert_eq!((report.discarded, report.completed), (1, 1));
    Ok(())
}

#[tokio::test]
async fn maximum_limits_reach_open_without_allocating_slot_arrays() -> Result<()> {
    let max = i64::from(i32::MAX);
    let options = WorkerOptions {
        activities: max,
        entities: max,
        orchestrations: max,
        ..Default::default()
    };
    let bytes = AllocatedBytes::start();
    let mut sessions = WorkerSessions::new(options.prepare(Registry::default())?);
    let (run, _handle) = sessions.begin();
    let (start, _calls) = dispatch();
    let failure = run
        .drive(
            async { Err::<Stream, _>(anyhow!("factory failed")) },
            receive,
            start,
            pending(),
        )
        .await
        .unwrap_err();
    let total = bytes.finish();
    assert_eq!(failure.to_string(), "factory failed");
    assert!(
        total < (1 << 20),
        "maximum concurrency allocated {total} bytes"
    );
    Ok(())
}

#[test]
fn executor_defaults_are_validated_before_worker_overrides() -> Result<()> {
    use ExecutorOption::{Timer, Versions};
    let registry = Registry {
        activities: &[("echo", "1.0"), ("echo", "2.0")],
        ..Default::default()
    };
    let generic = TaskVersions {
        strategy: VersionMatch::Strict,
        worker: "2.0",
        failure: Mismatch::Reject,
    };
    let worker = TaskVersions {
        worker: "1.0",
        ..generic
    };
    let options = WorkerOptions {
        selection: durabletask::worker_options::Selection::Automatic,
        ..Default::default()
    };
    assert!(admission(options.clone(), registry, None, [None]).is_err());
    assert!(
        admission(
            WorkerOptions {
                timer_ns: Some(-1),
                ..options.clone()
            },
            registry,
            None,
            []
        )
        .is_err()
    );
    assert!(
        admission(options.clone(), registry, None, [])?
            .subscription
            .timer_interval
            .is_none()
    );
    let hour = 3_600_000_000_000;
    for (timer_ns, seconds) in [(None, 3600), (Some(0), 259200), (Some(2 * hour), 7200)] {
        let prepared = admission(
            WorkerOptions {
                timer_ns,
                ..options.clone()
            },
            registry,
            Some(worker),
            [Some(Timer(hour)), Some(Versions(generic))],
        )?;
        assert_eq!(
            prepared.subscription.timer_interval,
            Some(Duration::from_secs(seconds))
        );
        assert!(prepared.subscription.routing.activity("echo", "1.0"));
        assert!(!prepared.subscription.routing.activity("echo", "2.0"));
    }
    Ok(())
}

struct Chunks(std::vec::IntoIter<Result<HistoryChunk, Status>>);
impl HistoryStream for Chunks {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
        self.0.next().transpose()
    }
}
#[tokio::test]
async fn streamed_reads_preserve_service_categories_and_callback_errors() -> Result<()> {
    let query = HistoryQuery::new("", 0, 0)?;
    let codec = durabletask::payload::PayloadCodec::disabled();
    for (status, category) in [
        (Status::not_found("missing"), ClientError::InstanceNotFound),
        (
            Status::unimplemented("unsupported"),
            ClientError::FeatureNotSupported,
        ),
    ] {
        let error = query
            .session_history("instance", async move |_| Err::<Chunks, _>(status.into()))
            .await
            .unwrap_err();
        assert_eq!(error.downcast_ref::<ClientError>(), Some(&category));
        assert!(error.downcast_ref::<Status>().is_some());
    }
    let cancelled = Chunks(vec![Err(Status::cancelled("cancelled"))].into_iter());
    let mut visit = |_: HistoryEvent| -> Result<()> { panic!("unexpected delivery") };
    let failure = query
        .visit_history(
            &codec,
            "instance",
            async move |_| Ok(cancelled),
            Some(&mut visit),
        )
        .await
        .unwrap_err();
    assert_eq!(
        failure.downcast_ref::<ClientError>(),
        Some(&ClientError::Cancelled)
    );
    for (id, missing) in [("", false), ("instance", true)] {
        let error = query
            .visit_history(
                &codec,
                id,
                async |_| -> Result<Chunks> { panic!("invalid request reached transport") },
                if missing { None } else { Some(&mut visit) },
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClientError>(),
            Some(&ClientError::InvalidArgument)
        );
    }
    let events = Chunks(
        vec![
            Ok(HistoryChunk {
                events: vec![
                    HistoryEvent {
                        event_id: 7,
                        ..Default::default()
                    },
                    HistoryEvent::default(),
                ],
            }),
            Err(Status::internal("must stop")),
        ]
        .into_iter(),
    );
    let mut seen = vec![];
    let failure = query
        .visit_history(
            &codec,
            "instance",
            async move |_| Ok(events),
            Some(&mut |event: HistoryEvent| {
                seen.push(event.event_id);
                Err(Status::aborted("callback stopped").into())
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(seen, [7]);
    assert_eq!(
        failure.downcast_ref::<Status>().unwrap().message(),
        "callback stopped"
    );
    assert!(failure.downcast_ref::<ClientError>().is_none());
    Ok(())
}

#[tokio::test]
async fn nullable_pages_fail_before_local_tag_filtering() -> Result<()> {
    let query = OrchestrationQuery {
        tags: [("group".into(), "wanted".into())].into(),
        ..Default::default()
    };
    let state = OrchestrationState {
        instance_id: "unrelated".into(),
        ..Default::default()
    };
    for (response, reason) in [
        (None, "nil response"),
        (
            Some((vec![Some(state), None], None)),
            "orchestration state is nil",
        ),
    ] {
        let error = query
            .execute_nullable(async |_| Ok(response.clone()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(reason));
    }
    Ok(())
}

#[tokio::test]
async fn waits_surface_missing_instances_without_retry() -> Result<()> {
    for phase in [WaitFor::Start, WaitFor::Completion] {
        let mut calls = 0;
        let failure = phase
            .wait_with("missing", async |operation, request| {
                calls += 1;
                assert_eq!(operation, phase);
                assert_eq!(request.instance_id, "missing");
                Err(Status::not_found("missing instance"))
            })
            .await
            .unwrap_err();
        assert_eq!(
            failure.downcast_ref::<ClientError>(),
            Some(&ClientError::InstanceNotFound)
        );
        assert_eq!(calls, 1);
    }
    Ok(())
}

#[tokio::test]
async fn worker_history_preserves_order_across_twenty_thousand_chunks() -> Result<()> {
    let chunks = Chunks(
        (0..20_000)
            .map(|event_id| {
                Ok(HistoryChunk {
                    events: vec![HistoryEvent {
                        event_id,
                        ..Default::default()
                    }],
                })
            })
            .collect::<Vec<_>>()
            .into_iter(),
    );
    let request = OrchestratorRequest {
        instance_id: "one".into(),
        requires_history_streaming: true,
        ..Default::default()
    };
    let bytes = AllocatedBytes::start();
    let restored = WorkerLimits::default()
        .assemble(request, Default::default(), |body| async move {
            assert!(body.for_work_item_processing);
            Ok(chunks)
        })
        .await?;
    let total = bytes.finish();
    assert_eq!(restored.past_events.len(), 20_000);
    assert!(total / 20_000 < 8192, "history allocated {total} bytes");
    assert!(
        restored
            .past_events
            .iter()
            .map(|e| e.event_id)
            .eq(0..20_000)
    );
    Ok(())
}

#[tokio::test]
async fn rewind_assembles_history_and_reexternalizes_input_before_acknowledgement() -> Result<()> {
    use durabletask::{
        build_rewind_result,
        payload::{MemoryStore, PayloadCodec},
        wire::{
            history_event::EventType as Event,
            orchestrator_action::OrchestratorActionType as Action,
        },
        worker_completion::orchestration,
    };
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 8, 4096)?;
    let subscription =
        WorkerOptions::default().prepare_with_payloads(Registry::default(), &codec)?;
    let raw = r#""preserved large input""#;
    let mut reference = Some(raw.to_string());
    codec.externalize(&mut reference, Some("instance"))?;
    assert_ne!(reference.as_deref(), Some(raw));
    let record = |event_id, event| HistoryEvent {
        event_id,
        event_type: Some(event),
        ..Default::default()
    };
    let begin = || record(-1, Event::OrchestratorStarted(Default::default()));
    for streamed in [false, true] {
        let mut past = vec![
            begin(),
            record(
                -1,
                Event::ExecutionStarted(ExecutionStartedEvent {
                    name: "workflow".into(),
                    input: reference.clone(),
                    orchestration_instance: Some(OrchestrationInstance {
                        instance_id: "instance".into(),
                        execution_id: Some("old".into()),
                    }),
                    ..Default::default()
                }),
            ),
            record(
                0,
                Event::TaskScheduled(TaskScheduledEvent {
                    name: "bad".into(),
                    input: reference.clone(),
                    ..Default::default()
                }),
            ),
            record(
                -1,
                Event::TaskFailed(TaskFailedEvent {
                    task_scheduled_id: 0,
                    failure_details: Some(TaskFailureDetails {
                        error_message: "failed".into(),
                        ..Default::default()
                    }),
                }),
            ),
            record(
                -1,
                Event::ExecutionCompleted(ExecutionCompletedEvent {
                    orchestration_status: OrchestrationStatus::Failed.into(),
                    ..Default::default()
                }),
            ),
        ];
        let request = OrchestratorRequest {
            instance_id: "instance".into(),
            execution_id: Some("old".into()),
            past_events: if streamed {
                vec![]
            } else {
                std::mem::take(&mut past)
            },
            new_events: vec![
                begin(),
                record(-1, Event::ExecutionRewound(Default::default())),
            ],
            requires_history_streaming: streamed,
            ..Default::default()
        };
        let limits = WorkerLimits::default();
        let request = limits
            .assemble(request, Default::default(), |body| async move {
                assert!(streamed && body.for_work_item_processing);
                assert_eq!(body.execution_id.as_deref(), Some("old"));
                let tail = past.split_off(2);
                Ok(Chunks(
                    vec![
                        Ok(HistoryChunk { events: past }),
                        Ok(HistoryChunk { events: tail }),
                    ]
                    .into_iter(),
                ))
            })
            .await?;
        let delivery = orchestration(
            &codec,
            request,
            "completion-token".into(),
            limits,
            |request| {
                let Some(Event::ExecutionStarted(start)) = &request.past_events[1].event_type
                else {
                    panic!()
                };
                assert_eq!(start.input.as_deref(), Some(raw));
                build_rewind_result(&request, "replacement")
            },
        )
        .await;
        let mut replies = 0;
        let result = delivery
            .send_with(
                &subscription,
                async |rpc| {
                    replies += 1;
                    let Rpc::Orchestration(response) = rpc else {
                        panic!("unexpected settlement")
                    };
                    assert_eq!(response.completion_token, "completion-token");
                    assert!(response.custom_status.is_none());
                    assert_eq!(response.actions.len(), 1);
                    let Some(Action::RewindOrchestration(action)) =
                        &response.actions[0].orchestrator_action_type
                    else {
                        panic!()
                    };
                    assert_eq!(action.new_history.len(), 4);
                    assert!(matches!(
                        action.new_history[3].event_type,
                        Some(Event::ExecutionRewound(_))
                    ));
                    let Some(Event::ExecutionStarted(start)) = &action.new_history[1].event_type
                    else {
                        panic!()
                    };
                    assert_eq!(
                        start
                            .orchestration_instance
                            .as_ref()
                            .unwrap()
                            .execution_id
                            .as_deref(),
                        Some("replacement")
                    );
                    let mut body = start.input.clone();
                    assert_ne!(body.as_deref(), Some(raw));
                    codec.hydrate(&mut body)?;
                    assert_eq!(body.as_deref(), Some(raw));
                    Ok(())
                },
                async |_| panic!("unexpected retry"),
            )
            .await?;
        assert!(matches!(result, Settlement::Completed));
        assert_eq!(replies, 1);
    }
    Ok(())
}

#[tokio::test]
async fn default_entity_read_honors_visibility_and_instance_identity() -> Result<()> {
    let id = durabletask::EntityId::new("counter", "key")?;
    assert!(
        id.read_session(None, async |request| {
            assert!(request.include_state);
            Ok(GetEntityResponse::default())
        })
        .await?
        .is_none()
    );
    for exclude in [None, Some(true)] {
        let read = id
            .read_session(exclude, async |request| {
                assert_eq!(request.instance_id, "@counter@key");
                assert_eq!(request.include_state, exclude.is_none());
                Ok(GetEntityResponse {
                    exists: true,
                    entity: Some(EntityMetadata {
                        instance_id: request.instance_id,
                        serialized_state: Some("42".into()),
                        ..Default::default()
                    }),
                })
            })
            .await?
            .unwrap();
        assert_eq!(read.state_included(), exclude.is_none());
        if exclude.is_some() {
            assert!(read.metadata().serialized_state.is_none());
            assert!(read.decode::<i32>().is_err());
        } else {
            assert_eq!(read.decode::<i32>()?, Some(42));
        }
    }
    assert!(
        id.read_session(None, async |_| Ok(GetEntityResponse {
            exists: true,
            entity: Some(EntityMetadata {
                instance_id: "@counter@other".into(),
                ..Default::default()
            })
        }))
        .await
        .is_err()
    );
    Ok(())
}

// The existing history_conversion integration binary counts allocations. Here
// measure requested bytes instead, including replacements during vector growth.
// Each Tokio test runs on its own current-thread runtime.
use durabletask::{
    payload::{AsyncPayloadStore, PayloadCodec, PayloadError, PayloadPolicy},
    resilience::WorkerPolicy,
    worker_filters::{WorkerChannel, WorkerIo},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::Arc,
};
thread_local! {static BYTES:Cell<Option<usize>>=const{Cell::new(None)};}
struct CountingSystem;
#[global_allocator]
static ALLOCATOR: CountingSystem = CountingSystem;
// SAFETY: System handles all allocation and deallocation with the supplied
// layouts. The counter uses destructor-free constant TLS and cannot unwind.
unsafe impl GlobalAlloc for CountingSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = BYTES.try_with(|n| {
            if let Some(value) = n.get() {
                n.set(Some(value.saturating_add(layout.size())))
            }
        });
        // SAFETY: The caller provides a valid layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: System allocated ptr with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}
struct AllocatedBytes;
impl AllocatedBytes {
    fn start() -> Self {
        assert!(BYTES.replace(Some(0)).is_none());
        Self
    }
    fn finish(self) -> usize {
        BYTES.get().unwrap()
    }
}
impl Drop for AllocatedBytes {
    fn drop(&mut self) {
        BYTES.set(None)
    }
}

#[tokio::test]
async fn stop_wins_against_buffered_delivery_before_or_during_final_ack() -> Result<()> {
    for accepted in [false, true] {
        let mut sessions = sessions(1)?;
        let (run, handle) = sessions.begin();
        let (tx, stream, mut closed) = stream();
        let (start, mut calls) = dispatch();
        let (entered, ready) = oneshot::channel();
        let mut entered = Some(entered);
        let mut reads = 0;
        if accepted {
            enqueue(&tx, &["accepted"]);
        }
        let owner = run.drive(
            async { Ok(stream) },
            async |stream: &mut Stream| {
                reads += 1;
                if reads == 1 + usize::from(accepted) {
                    entered.take().unwrap().send(()).unwrap();
                }
                receive(stream).await
            },
            start,
            pending(),
        );
        let controller = async move {
            ready.await.unwrap();
            let last = if accepted {
                Some(started(&mut calls, "accepted").await)
            } else {
                None
            };
            handle.stop();
            if let Some(last) = last {
                complete(last);
            }
            enqueue(&tx, &["stale"]);
            assert!(matches!(
                closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(handle.wait().await, WorkerExit::Drained);
            assert!(closed.await.is_err());
            assert!(calls.recv().await.is_none());
        };
        let (report, ()) = tokio::join!(owner, controller);
        let report = report?;
        assert_eq!(report.completed, usize::from(accepted));
        assert_eq!(
            (report.abandoned, report.unconfirmed, report.discarded),
            (0, 0, 0)
        );
        assert_eq!(reads, 1 + usize::from(accepted));
    }
    Ok(())
}

#[tokio::test]
async fn shutdown_expiry_cancels_blocked_release_after_the_accepted_ack() -> Result<()> {
    let mut sessions = sessions(1)?;
    let (run, handle) = sessions.begin();
    let shutdown = run.shutdown_control();
    let (tx, stream, mut closed) = stream();
    let (start, mut calls) = dispatch();
    let (settled, finished) = oneshot::channel();
    let mut settled = Some(settled);
    let mut start = start;
    let (notified, registered) = oneshot::channel();
    let mut barrier = Some(notified);
    let owner = run.drive(
        async { Ok(stream) },
        async |stream: &mut Stream| {
            let work = receive(stream).await?;
            if work
                .as_ref()
                .is_some_and(|item| item.completion_token == "ping")
            {
                barrier.take().unwrap().send(()).unwrap();
            }
            Ok(work)
        },
        move |job| {
            let signal = matches!(&job,Job::Execute(item) if item.completion_token=="running")
                .then(|| settled.take().unwrap());
            let response = start(job);
            async move {
                let value = response.await?;
                if let Some(signal) = signal {
                    signal.send(()).unwrap();
                }
                Ok(value)
            }
        },
        pending(),
    );
    let controller = async move {
        enqueue(&tx, &["running", "queued", "ping"]);
        let active = started(&mut calls, "running").await;
        registered.await.unwrap();
        handle.stop();
        let (Job::Abandon(Lease::Activity(token)), mut release) = calls.recv().await.unwrap()
        else {
            panic!("expected abandonment")
        };
        assert_eq!(token, "queued");
        complete(active);
        finished.await.unwrap();
        assert!(matches!(
            closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(!release.is_closed());
        let error = shutdown.shutdown_until(async {}).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ClientError>(),
            Some(&ClientError::DeadlineExceeded)
        );
        release.closed().await;
        assert!(closed.await.is_err());
        assert_eq!(handle.wait().await, WorkerExit::Failed);
        assert!(calls.recv().await.is_none());
    };
    let (report, ()) = tokio::join!(owner, controller);
    let report = report?;
    assert_eq!(
        (report.completed, report.abandoned, report.unconfirmed),
        (1, 0, 1)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn recovery_budget_is_fixed_by_first_failed_settlement() -> Result<()> {
    let mut sessions = sessions(3)?.recover_unconfirmed(true);
    let (run, _handle) = sessions.begin();
    let (tx, stream, mut closed) = stream();
    let (mut start, mut calls) = dispatch();
    let (signal, mut finished) = mpsc::unbounded_channel();
    enqueue(&tx, &["first", "second", "held"]);
    let owner = run.drive(
        async { Ok(stream) },
        receive,
        move |job| {
            let work = start(job);
            let signal = signal.clone();
            async move {
                let result = work.await;
                if result.is_err() {
                    signal.send(()).unwrap();
                }
                result
            }
        },
        pending(),
    );
    tokio::pin!(owner);
    let origin = tokio::time::Instant::now();
    // Withhold the generation owner while the spawned settlements finish.
    let (first, second, last) = tokio::select! {
        report=&mut owner=>panic!("early exit: {report:?}"),
        jobs=async{(started(&mut calls,"first").await,started(&mut calls,"second").await,started(&mut calls,"held").await)}=>jobs
    };
    first.send(Err(anyhow!("first"))).unwrap();
    finished.recv().await.unwrap();
    tokio::time::advance(Duration::from_secs(15)).await;
    second.send(Err(anyhow!("second"))).unwrap();
    finished.recv().await.unwrap();
    let controller = async move {
        tokio::time::advance(Duration::from_millis(14_999)).await;
        assert!(matches!(
            closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(closed.await.is_err());
        assert_eq!(
            tokio::time::Instant::now() - origin,
            Duration::from_secs(30)
        );
        complete(last);
        drop(tx);
    };
    let (report, ()) = tokio::join!(owner, controller);
    let report = report?;
    assert_eq!((report.completed, report.unconfirmed), (1, 2));
    assert_eq!(report.reconnect_after, Some(Duration::from_millis(1)));
    Ok(())
}

enum UploadFailure {
    Transient,
    Denied,
    Private,
}
impl PayloadPolicy for UploadFailure {}
impl AsyncPayloadStore for UploadFailure {
    async fn upload_async(&self, data: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        assert!(data.len() > 16);
        let private = Arc::new(std::io::Error::other("internal diagnostic"));
        Err(match self {
            Self::Transient => PayloadError::Store(private),
            Self::Denied => PublicStoreFailure::permanent("403 forbidden"),
            Self::Private => PayloadError::PermanentStore(private),
        })
    }
    async fn download_async(&self, _: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
        panic!("inline input must not require storage")
    }
}

#[tokio::test]
async fn entity_upload_failure_then_rejected_completion_releases_original_token() -> Result<()> {
    let codec = PayloadCodec::new(Some(&UploadFailure::Transient), 16, 1024)?;
    let policy = WorkerOptions::default().prepare_with_payloads(Registry::default(), &codec)?;
    let delivery = durabletask::worker_completion::entity(
        &codec,
        Some(EntityRequest {
            instance_id: "@counter@key".into(),
            ..Default::default()
        }),
        "token".into(),
        65536,
        |_| {
            Ok(Some(EntityBatchResult {
                entity_state: Some("x".repeat(64)),
                ..Default::default()
            }))
        },
    )
    .await;
    let mut sent = vec![];
    let outcome = delivery
        .send_with(
            &policy,
            async |rpc| match rpc {
                Rpc::Entity(batch) => {
                    assert_eq!(batch.completion_token, "token");
                    assert!(
                        batch.results.is_empty()
                            && batch.entity_state.is_none()
                            && batch.actions.is_empty()
                    );
                    assert_eq!(batch.failure_details.unwrap().error_type, "PayloadError");
                    sent.push("failure");
                    Err(Status::invalid_argument("cannot complete").into())
                }
                Rpc::Abandon(work) => {
                    assert_eq!(work.completion_token, "token");
                    assert!(matches!(work.request, Some(Request::EntityRequestV2(_))));
                    sent.push("release");
                    Ok(())
                }
                _ => panic!("wrong settlement"),
            },
            async |_| panic!("permanent RPC rejection must not retry"),
        )
        .await?;
    assert!(matches!(outcome, Settlement::Abandoned(_)));
    assert_eq!(sent, ["failure", "release"]);
    Ok(())
}

#[tokio::test]
async fn permanent_upload_failure_keeps_unlock_and_only_publishes_safe_reason() -> Result<()> {
    use durabletask::wire::{
        history_event::EventType, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    };
    for (store, reason) in [
        (UploadFailure::Denied, "403 forbidden"),
        (UploadFailure::Private, "payload storage failed"),
    ] {
        let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
        let policy = WorkerOptions::default().prepare_with_payloads(Registry::default(), &codec)?;
        let request = OrchestratorRequest {
            instance_id: "instance".into(),
            new_events: vec![HistoryEvent {
                event_type: Some(EventType::ExecutionStarted(ExecutionStartedEvent {
                    name: "flow".into(),
                    input: Some(r#""input""#.into()),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let unlock = OrchestratorAction {
            id: 3,
            orchestrator_action_type: Some(Action::SendEntityMessage(SendEntityMessageAction {
                entity_message_type: Some(Message::EntityUnlockSent(EntityUnlockSentEvent {
                    critical_section_id: "section".into(),
                    target_instance_id: Some("@counter@key".into()),
                    ..Default::default()
                })),
            })),
        };
        let delivery = durabletask::worker_completion::orchestration(
            &codec,
            request,
            "token".into(),
            WorkerLimits::default(),
            |_| {
                Ok(OrchestratorResponse {
                    custom_status: Some("status".into()),
                    actions: vec![
                        OrchestratorAction {
                            id: 1,
                            orchestrator_action_type: Some(Action::ScheduleTask(
                                ScheduleTaskAction {
                                    name: "work".into(),
                                    ..Default::default()
                                },
                            )),
                        },
                        unlock.clone(),
                        OrchestratorAction {
                            id: 2,
                            orchestrator_action_type: Some(Action::CompleteOrchestration(
                                CompleteOrchestrationAction {
                                    orchestration_status: OrchestrationStatus::Completed.into(),
                                    result: Some("x".repeat(64)),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                })
            },
        )
        .await;
        let mut calls = 0;
        let result = delivery
            .send_with(
                &policy,
                async |rpc| {
                    calls += 1;
                    let Rpc::Orchestration(response) = rpc else {
                        panic!("expected terminal failure")
                    };
                    assert_eq!(response.completion_token, "token");
                    assert!(response.custom_status.is_none());
                    let [release, terminal] = response.actions.as_slice() else {
                        panic!("unexpected side effects")
                    };
                    assert_eq!(release, &unlock);
                    let Some(Action::CompleteOrchestration(completion)) =
                        &terminal.orchestrator_action_type
                    else {
                        panic!("missing failure")
                    };
                    assert!(completion.result.is_none());
                    assert_eq!(
                        completion.orchestration_status,
                        OrchestrationStatus::Failed as i32
                    );
                    let details = completion.failure_details.as_ref().unwrap();
                    assert_eq!(details.error_type, "LargePayloadPermanentFailure");
                    assert_eq!(details.error_message, reason);
                    assert!(details.is_non_retriable && details.inner_failure.is_none());
                    Ok(())
                },
                async |_| panic!("unexpected retry"),
            )
            .await?;
        assert!(matches!(result, Settlement::Completed));
        assert_eq!(calls, 1);
    }
    Ok(())
}

#[derive(Default)]
struct RecordedIo {
    routes: Option<(WorkerChannel, mpsc::UnboundedSender<(WorkerChannel, Rpc)>)>,
    acks: Vec<Rpc>,
    delays: Vec<Duration>,
}
impl WorkerIo for RecordedIo {
    async fn wait(&mut self, delay: Duration) {
        self.delays.push(delay);
    }
    async fn history(
        &mut self,
        _: OrchestratorRequest,
        _: WorkerLimits,
        _: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        panic!("activity requested history")
    }
    async fn settle(&mut self, rpc: Rpc) -> Result<()> {
        if let Some((channel, tx)) = &self.routes {
            assert!(tx.send((channel.clone(), rpc)).is_ok());
        } else {
            self.acks.push(rpc);
        }
        Ok(())
    }
}
#[tokio::test]
async fn explicit_version_overrides_generic_executor_even_without_wire_filters() -> Result<()> {
    let registry = Registry {
        activities: &[("registered", "1.0")],
        ..Default::default()
    };
    let worker = TaskVersions {
        strategy: VersionMatch::Strict,
        worker: "1.0",
        failure: Mismatch::Reject,
    };
    let generic = TaskVersions {
        worker: "2.0",
        ..worker
    };
    let policy = admission(
        WorkerOptions::default(),
        registry,
        Some(worker),
        [Some(ExecutorOption::Versions(generic))],
    )?;
    assert!(policy.subscription.request().work_item_filters.is_none());
    let mut io = RecordedIo::default();
    for version in ["1.0", "2.0"] {
        let mut work = item(version);
        let Some(Request::ActivityRequest(activity)) = &mut work.request else {
            panic!()
        };
        activity.version = Some(version.into());
        Job::Execute(Box::new(work))
            .dispatch(&policy, &mut io, async |_| {
                panic!("unregistered activity must not execute")
            })
            .await?;
    }
    let [Rpc::Activity(response), Rpc::Abandon(work)] = io.acks.as_slice() else {
        panic!("incorrect version handling")
    };
    assert_eq!(response.completion_token, "1.0");
    assert_eq!(
        response.failure_details.as_ref().unwrap().error_type,
        "ActivityTaskNotFound"
    );
    assert_eq!(work.completion_token, "2.0");
    assert_eq!(io.delays.len(), 1);
    Ok(())
}

#[tokio::test]
async fn invalid_session_sources_and_options_fail_before_dialing() -> Result<()> {
    use tonic::transport::Endpoint;
    let endpoint = Endpoint::from_static("http://127.0.0.1:8080");
    let registry = Some(Registry::default());
    let plan = || SessionPlan::new(WorkerOptions::default(), registry, None, []);
    assert_eq!(
        SessionPlan::new(WorkerOptions::default(), registry, None, [None])
            .err()
            .unwrap()
            .to_string(),
        "task executor option cannot be nil"
    );
    assert!(
        SessionPlan::new(
            WorkerOptions {
                capabilities: vec![WorkerCapability::LargePayloads.into()],
                ..Default::default()
            },
            registry,
            None,
            []
        )
        .err()
        .unwrap()
        .to_string()
        .contains("large-payload capability")
    );
    assert_eq!(
        SessionPlan::new(WorkerOptions::default(), None, None, [])
            .err()
            .unwrap()
            .to_string(),
        "task registry is required"
    );
    assert_eq!(
        plan()?
            .borrowed(&endpoint, None, &[], None)
            .err()
            .unwrap()
            .to_string(),
        "gRPC connection is required"
    );
    let missing: Option<fn() -> std::future::Ready<Result<WorkerChannel>>> = None;
    assert_eq!(
        plan()?
            .with_factory(&endpoint, 1, missing)
            .await
            .err()
            .unwrap()
            .to_string(),
        "connection factory is required"
    );
    let intake = WorkerChannel::lazy(&endpoint);
    let typed_nil: Option<WorkerChannel> = None;
    let err = plan()?
        .borrowed(&endpoint, Some(&intake), &[typed_nil], None)
        .err()
        .unwrap();
    assert!(err.to_string().contains("channel is nil"));
    let other = WorkerChannel::lazy(&Endpoint::from_static("http://127.0.0.1:8081"));
    assert!(
        plan()?
            .borrowed(&endpoint, Some(&intake), &[Some(other)], None)
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn borrowed_slots_keep_the_original_three_channels_across_streams() -> Result<()> {
    use tonic::transport::Endpoint;
    let endpoint = Endpoint::from_static("http://127.0.0.1:8080");
    let intake = WorkerChannel::lazy(&endpoint);
    let expected = [
        WorkerChannel::lazy(&endpoint),
        WorkerChannel::lazy(&endpoint),
        WorkerChannel::lazy(&endpoint),
    ];
    let mut selected = expected.clone().map(Some);
    let plan = SessionPlan::new(
        WorkerOptions {
            activities: 3,
            ..Default::default()
        },
        Some(Registry {
            activities: &[("echo", "")],
            ..Default::default()
        }),
        None,
        [],
    )?;
    let mut worker = plan.borrowed(&endpoint, Some(&intake), &selected, Some(3))?;
    selected[0] = Some(intake.clone());
    assert!(selected[0].as_ref().unwrap().same_connection(&intake));
    for generation in 0..2 {
        let (tx, stream, closed) = stream();
        let (routed, mut routes) = mpsc::unbounded_channel();
        let (stop, cancelled) = oneshot::channel();
        let owner = worker.drive(
            async |channel: WorkerChannel| {
                assert!(channel.same_connection(&intake));
                Ok(stream)
            },
            receive,
            move |job, channel, policy| {
                let mut io = RecordedIo {
                    routes: Some((channel, routed.clone())),
                    ..Default::default()
                };
                async move {
                    job.dispatch(&policy, &mut io, async |_| {
                        Ok(Rpc::Activity(ActivityResponse {
                            result: Some("done".into()),
                            ..Default::default()
                        }))
                    })
                    .await
                }
            },
            async {
                let _ = cancelled.await;
            },
        );
        let control = async {
            for i in 0..3 {
                enqueue(&tx, &[&format!("{generation}/{i}")]);
            }
            let mut seen = [false; 3];
            for _ in 0..3 {
                let (channel, Rpc::Activity(response)) = routes.recv().await.unwrap() else {
                    panic!("missing completion")
                };
                let i = expected
                    .iter()
                    .position(|candidate| channel.same_connection(candidate))
                    .unwrap();
                assert!(!std::mem::replace(&mut seen[i], true));
                assert!(!channel.same_connection(&intake));
                assert_eq!(response.result.as_deref(), Some("done"));
                assert_eq!(response.completion_token, format!("{generation}/{i}"));
            }
            if generation == 0 {
                tx.send(Err(Status::unavailable("reconnect").into()))
                    .unwrap();
            } else {
                stop.send(()).unwrap();
            }
            assert!(closed.await.is_err());
        };
        let (report, ()) = tokio::join!(owner, control);
        if generation == 0 {
            assert_eq!(
                report.unwrap_err().downcast_ref::<Status>().unwrap().code(),
                tonic::Code::Unavailable
            );
        } else {
            assert_eq!(report?.completed, 3);
        }
    }
    drop(worker);
    let preserved = durabletask::worker_filters::CompletionChannels::borrowed(
        &intake,
        &expected.each_ref().map(Some),
        Some(3),
    )?;
    assert!(preserved.intake().same_connection(&intake));
    Ok(())
}

use durabletask::{
    EntityId, SignalEntityOptions,
    local_host::LocalHost,
    scheduled_models::ScheduleCreationOptions,
    schedules::{ScheduleBackend, ScheduledTaskClient},
    worker_filters::CompletionChannels,
};
use std::task::{Context as TaskContext, Poll};
use tonic::{
    Code, Request as GrpcRequest, Response as GrpcResponse,
    body::Body,
    codegen::{BoxFuture, Service, http},
};

// Exercise tonic's own codec and response framing, including trailing metadata.
struct Frames(bool);
impl tonic::server::ServerStreamingService<()> for Frames {
    type Response = ();
    type ResponseStream = tonic::codegen::BoxStream<()>;
    type Future = std::future::Ready<Result<GrpcResponse<Self::ResponseStream>, Status>>;
    fn call(&mut self, _: GrpcRequest<()>) -> Self::Future {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("reply-end", "trailer".parse().unwrap());
        let mut frames = Vec::new();
        if !self.0 {
            frames.push(Ok(()));
        }
        frames.push(Err(Status::with_metadata(Code::Ok, "", metadata)));
        let stream: Self::ResponseStream = Box::pin(tonic::codegen::tokio_stream::iter(frames));
        let mut response = GrpcResponse::new(stream);
        response
            .metadata_mut()
            .insert("reply-start", "header".parse().unwrap());
        std::future::ready(Ok(response))
    }
}
struct LocalRpc {
    channel: WorkerChannel,
    seen: mpsc::UnboundedSender<(WorkerChannel, String)>,
}
impl Service<http::Request<Body>> for LocalRpc {
    type Response = http::Response<Body>;
    type Error = Status;
    type Future = BoxFuture<Self::Response, Status>;
    fn poll_ready(&mut self, _: &mut TaskContext<'_>) -> Poll<Result<(), Status>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        assert_eq!(req.headers()["workerid"], "one-worker");
        assert_eq!(req.headers()["test-context"], "preserved");
        let path = req.uri().path();
        assert!(
            self.seen
                .send((self.channel.clone(), path.to_owned()))
                .is_ok()
        );
        let streaming = path.ends_with("/GetWorkItems") || path.ends_with("/StreamInstanceHistory");
        Box::pin(async move {
            let mut server = tonic::server::Grpc::new(tonic_prost::ProstCodec::<(), ()>::default());
            Ok(server.server_streaming(Frames(streaming), req).await)
        })
    }
}
fn tagged<T>(body: T) -> GrpcRequest<T> {
    let mut request = GrpcRequest::new(body);
    request
        .metadata_mut()
        .insert("workerid", "one-worker".parse().unwrap());
    request
        .metadata_mut()
        .insert("test-context", "preserved".parse().unwrap());
    request
}
#[tokio::test]
async fn generated_rpc_routes_only_exact_settlements_and_keeps_call_options() -> Result<()> {
    use task_hub_sidecar_service_client::TaskHubSidecarServiceClient;
    let endpoint = tonic::transport::Endpoint::from_static("http://127.0.0.1:8080");
    let channels: [WorkerChannel; 4] = std::array::from_fn(|_| WorkerChannel::lazy(&endpoint));
    let pool = CompletionChannels::borrowed(
        &channels[0],
        &[Some(&channels[1]), Some(&channels[2]), Some(&channels[3])],
        Some(3),
    )?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut transport = CompletionTransport::new(pool, move |channel: &WorkerChannel| LocalRpc {
        channel: channel.clone(),
        seen: tx.clone(),
    });
    let mut client = TaskHubSidecarServiceClient::new(transport.clone());
    let mut observed = |index: usize, method: &str| {
        let (actual, path) = rx.try_recv().unwrap();
        assert!(
            actual.same_connection(&channels[index]),
            "wrong channel on {path}"
        );
        assert_eq!(path, format!("/TaskHubSidecarService/{method}"));
    };
    macro_rules! unary {
        ($call:ident,$body:expr,$method:literal,$slot:literal) => {{
            let response = client.$call(tagged($body)).await?;
            observed($slot, $method);
            assert_eq!(response.metadata().get("reply-start").unwrap(), "header");
            assert_eq!(response.metadata().get("reply-end").unwrap(), "trailer");
        }};
    }
    unary!(hello, (), "Hello", 0);
    unary!(
        complete_activity_task,
        ActivityResponse::default(),
        "CompleteActivityTask",
        1
    );
    unary!(
        complete_orchestrator_task,
        OrchestratorResponse::default(),
        "CompleteOrchestratorTask",
        2
    );
    unary!(
        complete_entity_task,
        EntityBatchResult::default(),
        "CompleteEntityTask",
        3
    );
    unary!(
        abandon_task_activity_work_item,
        AbandonActivityTaskRequest::default(),
        "AbandonTaskActivityWorkItem",
        1
    );
    unary!(
        abandon_task_orchestrator_work_item,
        AbandonOrchestrationTaskRequest::default(),
        "AbandonTaskOrchestratorWorkItem",
        2
    );
    unary!(
        abandon_task_entity_work_item,
        AbandonEntityTaskRequest::default(),
        "AbandonTaskEntityWorkItem",
        3
    );
    unary!(
        get_instance,
        GetInstanceRequest::default(),
        "GetInstance",
        0
    );
    let mut work = client
        .get_work_items(tagged(GetWorkItemsRequest::default()))
        .await?
        .into_inner();
    observed(0, "GetWorkItems");
    assert!(work.message().await?.is_none());
    let mut history = client
        .stream_instance_history(tagged(StreamInstanceHistoryRequest::default()))
        .await?
        .into_inner();
    observed(0, "StreamInstanceHistory");
    assert!(history.message().await?.is_none());
    for path in [
        "/TaskHubSidecarService/CompleteActivityTaskExtra",
        "/OtherService/CompleteActivityTask",
        "/TaskHubSidecarService/AbandonAnything",
    ] {
        let request = http::Request::builder()
            .uri(path)
            .header("workerid", "one-worker")
            .header("test-context", "preserved")
            .body(Body::empty())?;
        let _response = transport.call(request).await?;
        let (channel, method) = rx.try_recv()?;
        assert!(channel.same_connection(&channels[0]));
        assert_eq!(method, path);
    }
    let mut limited = client.clone().max_encoding_message_size(1);
    let activity = ActivityResponse {
        result: Some("too large".into()),
        ..Default::default()
    };
    let mut bounded = async |limit: usize| {
        let request = worker_request_with_limit(tagged(activity.clone()), limit)?;
        client.complete_activity_task(request).await
    };
    assert_eq!(
        bounded(1).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let response = bounded(prost::Message::encoded_len(&activity)).await?;
    assert_eq!(response.metadata().get("reply-end").unwrap(), "trailer");
    assert!(rx.try_recv()?.0.same_connection(&channels[1]));
    let failure = limited
        .complete_activity_task(tagged(activity.clone()))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::OutOfRange);
    assert!(failure.message().contains("limit is: 1"));
    client.complete_activity_task(tagged(activity)).await?;
    assert!(rx.try_recv()?.0.same_connection(&channels[2]));
    assert!(rx.try_recv()?.0.same_connection(&channels[3]));
    Ok(())
}

#[test]
fn sample_ids_are_unique_and_success_requires_completed_state() -> Result<()> {
    let id = sample_instance_id("example");
    assert!(id.starts_with("sample-example-"));
    assert_ne!(id, sample_instance_id("example"));
    assert!(require_completed(None).is_err());
    for code in [0, 1, 2, 3, 4, 5, 6, 7, 99] {
        let state = OrchestrationState {
            instance_id: id.clone(),
            orchestration_status: code,
            ..Default::default()
        };
        if code == 1 {
            assert_eq!(require_completed(Some(&state))?.instance_id, id);
        } else {
            assert!(require_completed(Some(&state)).is_err());
        }
    }
    Ok(())
}

#[tokio::test]
async fn bounded_worker_scope_preserves_the_original_exit_and_late_activity() -> Result<()> {
    for mode in ["completed", "cancelled", "held"] {
        let mut sessions = sessions(1)?;
        let (run, handle) = sessions.begin();
        let (tx, stream, mut closed) = stream();
        let (opened, ready) = oneshot::channel();
        let (start, mut calls) = dispatch();
        let did_open = std::cell::Cell::new(false);
        let mut owner = std::pin::pin!(run.drive(
            async {
                did_open.set(true);
                opened.send(()).unwrap();
                Ok(stream)
            },
            receive,
            start,
            pending()
        ));
        let mut held = None;
        let result = run_with_worker(
            &handle,
            owner.as_mut(),
            async {
                ready.await?;
                if mode == "held" {
                    enqueue(&tx, &["accepted"]);
                    held = Some(started(&mut calls, "accepted").await);
                    anyhow::bail!("injected completion wait failure");
                }
                let state = WaitFor::Completion
                    .wait_with("run", async |_, req| {
                        Ok(GetInstanceResponse {
                            exists: true,
                            orchestration_state: Some(OrchestrationState {
                                instance_id: req.instance_id,
                                orchestration_status: OrchestrationStatus::Completed.into(),
                                output: Some(r#""echo:run""#.into()),
                                ..Default::default()
                            }),
                        })
                    })
                    .await?;
                Ok(require_completed(Some(&state))?.output.clone())
            },
            async {
                if mode != "cancelled" {
                    pending::<()>().await;
                }
            },
            async {
                if mode != "held" {
                    pending::<()>().await;
                }
            },
        )
        .await;
        match mode {
            "completed" => {
                assert_eq!(result?.as_deref(), Some(r#""echo:run""#));
                assert_eq!(handle.wait().await, WorkerExit::Drained);
            }
            "cancelled" => {
                assert_eq!(
                    result.unwrap_err().downcast_ref::<ClientError>(),
                    Some(&ClientError::Cancelled)
                );
                assert!(!did_open.get());
            }
            _ => {
                let err = result.unwrap_err();
                assert_eq!(
                    err.downcast_ref::<ClientError>(),
                    Some(&ClientError::DeadlineExceeded)
                );
                let message = format!("{err:#}");
                assert!(
                    message.contains("injected completion wait failure")
                        && message.contains("wait for Run worker shutdown")
                );
                assert!(matches!(
                    closed.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                let ack = held.take().unwrap();
                assert!(!ack.is_closed());
                complete(ack);
                assert_eq!(owner.await?.completed, 1);
                assert_eq!(handle.wait().await, WorkerExit::Drained);
            }
        }
    }
    Ok(())
}

struct LateSchedule {
    host: LocalHost,
    operations: Vec<serde_json::Value>,
    mode: &'static str,
    reads: usize,
    closed: oneshot::Receiver<()>,
}
impl LateSchedule {
    fn progress(&mut self) -> Result<()> {
        let mut registry = durabletask::task_registry::TaskRegistry::default();
        durabletask::scheduler_client::register_scheduled_tasks(&mut registry, "")?;
        self.host.drive(&registry.executor(), 32)?;
        Ok(())
    }
}
impl ScheduleBackend for LateSchedule {
    async fn start_schedule_operation(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.operations
            .push(serde_json::from_str(request.input.as_deref().unwrap())?);
        let id = request.instance_id.clone();
        self.host
            .start(request)
            .map_err(|code| anyhow!("{code:?}"))?;
        Ok(id)
    }
    async fn wait_schedule_operation(
        &mut self,
        id: &str,
        _: Duration,
    ) -> Result<OrchestrationState> {
        if self.operations.len() == 1 {
            return Err(ClientError::DeadlineExceeded.into());
        }
        assert!(matches!(
            self.closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        self.progress()?;
        let state = self.host.metadata(id).unwrap();
        require_completed(Some(&state))?;
        if self.mode == "delete" {
            anyhow::bail!("injected delete wait failure");
        }
        Ok(state)
    }
    async fn read_schedule_entity(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        self.reads += 1;
        if self.mode == "lookup" {
            anyhow::bail!("injected creation lookup failure");
        }
        let observed = self.host.get_entity(id, true);
        if self.reads == 1 {
            assert!(observed.is_none());
            self.progress()?;
            assert!(self.host.get_entity(id, true).is_some());
        }
        Ok(observed)
    }
    async fn query_schedule_entities(
        &mut self,
        _: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        panic!("cleanup must target a single owned schedule")
    }
}

#[tokio::test]
async fn late_schedule_creation_is_observed_before_deletion_and_keeps_both_errors() -> Result<()> {
    for mode in ["ok", "delete", "lookup"] {
        let mut sessions = sessions(1)?;
        let (worker, handle) = sessions.begin();
        let (_tx, stream, closed) = stream();
        let (start, _calls) = dispatch();
        let (opened, ready) = oneshot::channel();
        let mut owner = std::pin::pin!(worker.drive(
            async {
                opened.send(()).unwrap();
                Ok(stream)
            },
            receive,
            start,
            pending()
        ));
        let mut backend = LateSchedule {
            host: LocalHost::default(),
            operations: vec![],
            mode,
            reads: 0,
            closed,
        };
        let id = sample_instance_id("schedule");
        let entity = EntityId::new("schedule", &id)?;
        let error = run_with_worker(
            &handle,
            owner.as_mut(),
            async {
                ready.await?;
                let mut tasks = ScheduledTaskClient::new(&mut backend);
                let mut schedule = tasks.schedule(&id)?;
                let mut options = ScheduleCreationOptions::new(&id, "sample_target", 3600.)?;
                options.start_at = Some("2030-01-01T00:00:00Z".parse()?);
                let result = schedule.create(options).await;
                assert_eq!(
                    result.as_ref().unwrap_err().downcast_ref::<ClientError>(),
                    Some(&ClientError::DeadlineExceeded)
                );
                let mut opportunities = 1;
                let cleanup = delete_owned_schedule(
                    &mut schedule,
                    false,
                    async || {
                        assert!(opportunities > 0);
                        opportunities -= 1;
                    },
                    pending(),
                )
                .await;
                finish_cleanup(result, cleanup)
            },
            pending(),
            pending(),
        )
        .await
        .unwrap_err();
        assert_eq!(handle.wait().await, WorkerExit::Drained);
        assert_eq!(
            error.downcast_ref::<ClientError>(),
            Some(&ClientError::DeadlineExceeded)
        );
        assert_eq!(backend.operations[0]["OperationName"], "CreateSchedule");
        assert_eq!(backend.operations[0]["EntityId"], entity.to_string());
        let message = format!("{error:#}");
        if mode == "lookup" {
            assert!(
                message.contains("creation outcome")
                    && message.contains("injected creation lookup failure")
            );
            assert_eq!(backend.operations.len(), 1);
        } else {
            assert_eq!(backend.reads, 2);
            assert_eq!(backend.operations.len(), 2);
            assert_eq!(backend.operations[1]["OperationName"], "delete");
            assert_eq!(
                backend.operations[0]["EntityId"],
                backend.operations[1]["EntityId"]
            );
            assert!(backend.host.get_entity(&entity, true).is_none());
            if mode == "delete" {
                assert!(message.contains("injected delete wait failure"));
            } else {
                assert_eq!(message, ClientError::DeadlineExceeded.to_string());
            }
        }
    }
    Ok(())
}

fn apply_counter_operations(host: &mut LocalHost) -> Result<()> {
    let mut registry = durabletask::task_registry::TaskRegistry::default();
    registry.entities.register("counter", |ctx| {
        match ctx.operation() {
            "create" => ctx.set_state(&1)?,
            "delete" => ctx.delete_state(),
            other => panic!("unexpected entity operation {other}"),
        }
        Ok(None::<()>)
    })?;
    host.drive(&registry.executor(), 16)?;
    Ok(())
}
struct OwnedState {
    host: LocalHost,
    closed: oneshot::Receiver<()>,
    terminated: Vec<String>,
    waited: Vec<String>,
    purged: Vec<String>,
    signaled: Vec<String>,
    read: Vec<String>,
}
impl CleanupBackend for OwnedState {
    async fn status(&mut self, id: &str) -> Result<Option<OrchestrationStatus>> {
        Ok(Some(self.host.metadata(id).unwrap().orchestration_status()))
    }
    async fn terminate_owned(&mut self, id: &str) -> Result<()> {
        self.host.terminate(id, None, false).unwrap();
        self.terminated.push(id.into());
        Ok(())
    }
    async fn wait_terminal(&mut self, id: &str, _: Duration) -> Result<OrchestrationState> {
        assert_eq!(self.terminated.last().unwrap(), id);
        self.waited.push(id.into());
        Ok(self.host.metadata(id).unwrap())
    }
    async fn purge_owned(&mut self, id: &str) -> Result<()> {
        assert_eq!(self.waited.last().unwrap(), id);
        self.host.purge(id).unwrap();
        self.purged.push(id.into());
        Ok(())
    }
    async fn delete_entity(&mut self, id: &EntityId) -> Result<()> {
        assert!(matches!(
            self.closed.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(self.purged.len(), 3);
        self.host
            .signal_entity(SignalEntityOptions::default().into_request(id, "delete")?)?;
        self.signaled.push(id.to_string());
        Ok(())
    }
    async fn entity_exists(&mut self, id: &EntityId) -> Result<bool> {
        assert_eq!(self.signaled.len(), 6);
        self.read.push(id.to_string());
        if self.read.len() == 1 {
            apply_counter_operations(&mut self.host)?;
            anyhow::bail!("injected entity delete wait failure");
        }
        Ok(self.host.get_entity(id, false).is_some())
    }
}
#[tokio::test]
async fn expired_scenario_purges_terminated_instances_then_signals_every_entity_before_reads()
-> Result<()> {
    let mut sessions = sessions(1)?;
    let (worker, handle) = sessions.begin();
    let (_tx, stream, closed) = stream();
    let (start, _calls) = dispatch();
    let (opened, ready) = oneshot::channel();
    let mut owner = std::pin::pin!(worker.drive(
        async {
            opened.send(()).unwrap();
            Ok(stream)
        },
        receive,
        start,
        pending()
    ));
    let mut state = OwnedState {
        host: LocalHost::default(),
        closed,
        terminated: vec![],
        waited: vec![],
        purged: vec![],
        signaled: vec![],
        read: vec![],
    };
    let ids = ["counter", "transfer", "started"].map(sample_instance_id);

    let entities = (0..6)
        .map(|i| EntityId::new("counter", &format!("{}-{i}", ids[0])))
        .collect::<Result<Vec<_>>>()?;
    for id in &entities {
        state
            .host
            .signal_entity(SignalEntityOptions::default().into_request(id, "create")?)?;
    }
    apply_counter_operations(&mut state.host)?;
    assert!(
        entities
            .iter()
            .all(|id| state.host.get_entity(id, true).is_some())
    );
    for id in &ids {
        state
            .host
            .start(durabletask::start_request(id, "sample", None, None)?)
            .unwrap();
    }
    let error = run_with_worker(
        &handle,
        owner.as_mut(),
        async {
            ready.await?;
            let result = WaitFor::Completion
                .wait_with(&ids[0], async |_, _| {
                    Err(Status::deadline_exceeded("scenario expired"))
                })
                .await
                .map(|_| ());

            let cleanup = cleanup_owned(
                &mut state,
                &ids,
                &entities,
                Duration::from_secs(60),
                async || panic!("entities are absent"),
            )
            .await;
            finish_cleanup(result, cleanup)
        },
        pending(),
        pending(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<ClientError>(),
        Some(&ClientError::DeadlineExceeded)
    );
    assert!(format!("{error:#}").contains("injected entity delete wait failure"));
    assert_eq!(state.terminated, ids);
    assert_eq!(state.waited, ids);
    assert_eq!(state.purged, ids);
    assert_eq!(
        state.signaled,
        entities.iter().map(ToString::to_string).collect::<Vec<_>>()
    );
    assert_eq!(state.read, state.signaled);
    assert!(
        entities
            .iter()
            .all(|id| state.host.get_entity(id, true).is_none())
    );
    assert_eq!(handle.wait().await, WorkerExit::Drained);
    Ok(())
}
