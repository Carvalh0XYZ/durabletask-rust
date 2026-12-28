//! Go worker admission and settlement through the protobuf delivery boundary.
use anyhow::{Result, bail};
use durabletask::{
    VersionMatch,
    payload::{MemoryStore, PayloadCodec, PayloadError, PayloadPolicy, PayloadStore},
    resilience::WorkerPolicy,
    streamed_history::{HistoryStream, StreamError, WorkerLimits},
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        work_item::Request, *,
    },
    worker_drain::{WorkerExit, worker_run},
    worker_filters::*,
    worker_options::{Filters, Registry, Selection, WorkerOptions},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tonic::{Code, Status, transport::Endpoint};

#[derive(Default)]
struct Store {
    memory: MemoryStore,
    reads: AtomicUsize,
}
impl PayloadPolicy for Store {}
impl PayloadStore for Store {
    fn upload(&self, bytes: &[u8], instance: Option<&str>) -> Result<String, PayloadError> {
        self.memory.upload(bytes, instance)
    }
    fn download(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.memory.download(location, limit)
    }
}

struct History {
    chunk: Option<HistoryChunk>,
    silent: bool,
}
impl HistoryStream for History {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
        if self.silent {
            std::future::pending().await
        } else {
            Ok(self.chunk.take())
        }
    }
}

#[derive(Default)]
struct Sidecar {
    incoming: Vec<WorkItem>,
    forbidden: bool,
    history: Vec<HistoryEvent>,
    silent: bool,
    opened: usize,
    waits: Vec<Duration>,
    abandoned: Vec<(String, usize)>,
    activities: Vec<ActivityResponse>,
    entities: Vec<EntityBatchResult>,
    abandon_failures: usize,
    orchestrations: Vec<OrchestratorResponse>,
    executions: usize,
    subscription: Option<GetWorkItemsRequest>,
    expired: bool,
    real_wait: bool,
}
impl WorkerIntake for Sidecar {
    type Stream = std::vec::IntoIter<WorkItem>;
    async fn open(
        &mut self,
        _: &str,
        request: GetWorkItemsRequest,
        _: WorkerPolicy,
    ) -> Result<Self::Stream> {
        if self.forbidden {
            return Err(Status::permission_denied("forbidden").into());
        }
        self.subscription = Some(request);
        Ok(std::mem::take(&mut self.incoming).into_iter())
    }
    async fn receive(stream: &mut Self::Stream, _: WorkerPolicy) -> Result<Option<WorkItem>> {
        Ok(stream.next())
    }
}

impl WorkerIo for Sidecar {
    async fn wait(&mut self, delay: Duration) {
        self.waits.push(delay);
        if self.real_wait {
            tokio::time::sleep(delay).await;
        }
    }
    async fn history(
        &mut self,
        req: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        self.opened += 1;
        let stream = History {
            chunk: Some(HistoryChunk {
                events: std::mem::take(&mut self.history),
            }),
            silent: self.silent,
        };
        Ok(limits
            .assemble(req, policy, |body| async move {
                assert!(body.for_work_item_processing);
                assert_eq!(body.instance_id, "instance");
                Ok(stream)
            })
            .await?)
    }
    async fn settle(&mut self, settlement: Settlement) -> Result<()> {
        match settlement {
            Settlement::Abandon(item) => {
                let kind = match item.request.unwrap() {
                    Request::ActivityRequest(_) => "activity",
                    Request::OrchestratorRequest(_) => "orchestration",
                    Request::EntityRequestV2(_) => "entity",
                    _ => panic!("unexpected abandonment"),
                };
                assert_eq!(item.completion_token, format!("{kind}-token"));
                self.abandoned.push((kind.into(), self.waits.len()));
                if self.abandoned.len() <= self.abandon_failures {
                    return Err(Status::unavailable("temporary").into());
                }
            }
            Settlement::Activity(response) => {
                self.activities.push(response);
                if self.expired {
                    return Err(Status::not_found("work item not found").into());
                }
            }
            Settlement::Orchestration(response) => self.orchestrations.push(response),
            Settlement::Entity(response) => self.entities.push(response),
        }
        Ok(())
    }
}

fn activity(name: &str, version: &str) -> WorkItem {
    WorkItem {
        completion_token: "activity-token".into(),
        request: Some(Request::ActivityRequest(ActivityRequest {
            name: name.into(),
            version: Some(version.into()),
            task_id: 7,
            input: Some(r#""large input""#.into()),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}
fn event(kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        event_type: Some(kind),
        ..Default::default()
    }
}
fn started(name: &str, version: &str) -> HistoryEvent {
    event(Event::ExecutionStarted(ExecutionStartedEvent {
        name: name.into(),
        version: Some(version.into()),
        input: Some(r#""large input""#.into()),
        ..Default::default()
    }))
}
fn orchestration(req: OrchestratorRequest) -> WorkItem {
    WorkItem {
        completion_token: "orchestration-token".into(),
        request: Some(Request::OrchestratorRequest(req)),
    }
}
fn turn(name: &str, version: &str) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        new_events: vec![
            event(Event::OrchestratorStarted(Default::default())),
            started(name, version),
        ],
        ..Default::default()
    }
}
fn explicit(filters: Filters) -> WorkerOptions {
    WorkerOptions {
        selection: Selection::Explicit(filters),
        reconnect_ns: (300_000_000, 300_000_000),
        ..Default::default()
    }
}
fn named() -> Filters {
    Filters {
        named: WorkItemFilters {
            orchestrations: vec![OrchestrationFilter::new("allowed-orchestration", &["v1"])],
            activities: vec![ActivityFilter::new("allowed-activity", &["v1"])],
            ..Default::default()
        },
        ..Default::default()
    }
}
fn strict(failure: Mismatch) -> TaskVersions<'static> {
    TaskVersions {
        strategy: VersionMatch::Strict,
        worker: "1.0",
        failure,
    }
}

// The worker owns each lease until its settlement finishes. Execution deliberately
// accepts only activities so a falsely admitted orchestration fails the scenario.
async fn drive(
    worker: &Admission<'_>,
    io: &mut Sidecar,
    items: Vec<WorkItem>,
    store: &Store,
) -> Result<()> {
    let codec = PayloadCodec::new(Some(store), 16, 32)?;
    let (run, handle) = worker_run();
    let mut executed = 0;
    io.incoming = items;
    worker
        .run(
            io,
            "worker",
            run,
            async |mut item| {
                if let Some(Request::OrchestratorRequest(req)) = item.request.as_mut() {
                    codec.hydrate(req)?;
                }
                let Some(Request::ActivityRequest(ref mut req)) = item.request else {
                    bail!("unexpected execution")
                };
                codec.hydrate(req)?;
                Ok(Settlement::Activity(ActivityResponse {
                    instance_id: req
                        .orchestration_instance
                        .as_ref()
                        .unwrap()
                        .instance_id
                        .clone(),
                    task_id: req.task_id,
                    result: Some(r#""done""#.into()),
                    ..Default::default()
                }))
            },
            |outcome| {
                if outcome == Outcome::Executed {
                    executed += 1;
                }
                true
            },
        )
        .await?;
    io.executions = executed;
    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    Ok(())
}

#[tokio::test]
async fn scheduled_subscription_advertises_exact_task_versions() -> Result<()> {
    let mut options = explicit(Filters {
        named: WorkItemFilters {
            orchestrations: vec![OrchestrationFilter::new("orchestration", &["v1", "v2"])],
            activities: vec![ActivityFilter::new("activity", &["v3"])],
            ..Default::default()
        },
        reject_entities: true,
        ..Default::default()
    });
    options
        .capabilities
        .push(WorkerCapability::ScheduledTasks.into());
    let worker = Admission::new(options, Registry::default(), None)?;
    let mut io = Sidecar::default();
    drive(
        &worker,
        &mut io,
        vec![activity("activity", "v3")],
        &Store::default(),
    )
    .await?;
    let request = io.subscription.unwrap();
    assert_eq!(
        request.capabilities,
        [
            WorkerCapability::HistoryStreaming as i32,
            WorkerCapability::ScheduledTasks as i32
        ]
    );
    let filters = request.work_item_filters.unwrap();
    assert_eq!(
        filters.orchestrations,
        [OrchestrationFilter {
            name: "orchestration".into(),
            versions: vec!["v1".into(), "v2".into()]
        }]
    );
    assert_eq!(
        filters.activities,
        [ActivityFilter {
            name: "activity".into(),
            versions: vec!["v3".into()]
        }]
    );
    Ok(())
}

#[test]
fn invalid_activity_concurrency_prevents_admission() {
    assert!(
        Admission::new(
            WorkerOptions {
                activities: 0,
                ..Default::default()
            },
            Registry::default(),
            None
        )
        .is_err()
    );
}

#[tokio::test]
async fn unrestricted_activity_completes_after_filtered_orchestration_is_abandoned() -> Result<()> {
    let filters = Filters {
        named: WorkItemFilters {
            orchestrations: vec![OrchestrationFilter::new("allowed", &[])],
            ..Default::default()
        },
        ..Default::default()
    };
    let worker = Admission::new(explicit(filters), Registry::default(), None)?;
    let mut io = Sidecar::default();
    drive(
        &worker,
        &mut io,
        vec![
            orchestration(turn("other", "")),
            activity("any-activity", ""),
        ],
        &Store::default(),
    )
    .await?;
    assert!(io.subscription.unwrap().work_item_filters.is_none());
    assert_eq!(io.waits, [Duration::from_millis(300)]);
    assert_eq!(io.abandoned, [("orchestration".into(), 1)]);
    assert_eq!(io.activities.len(), 1);
    assert_eq!(io.executions, 1);
    Ok(())
}

#[tokio::test]
async fn filtered_entity_waits_before_returning_the_lease() -> Result<()> {
    let filters = Filters {
        named: WorkItemFilters {
            entities: vec![EntityFilter::new("counter")?],
            ..Default::default()
        },
        ..Default::default()
    };
    let worker = Admission::new(explicit(filters), Registry::default(), None)?;
    let mut io = Sidecar::default();
    let item = WorkItem {
        completion_token: "entity-token".into(),
        request: Some(Request::EntityRequestV2(EntityRequest {
            instance_id: "@other@key".into(),
            ..Default::default()
        })),
    };
    drive(&worker, &mut io, vec![item], &Store::default()).await?;
    assert_eq!(io.waits, [Duration::from_millis(300)]);
    assert_eq!(io.abandoned, [("entity".into(), 1)]);
    Ok(())
}

#[tokio::test]
async fn local_filters_reject_wrong_name_and_wrong_version_before_execution() -> Result<()> {
    let worker = Admission::new(explicit(named()), Registry::default(), None)?;
    let mut io = Sidecar::default();
    drive(
        &worker,
        &mut io,
        vec![
            orchestration(turn("other-orchestration", "v1")),
            activity("allowed-activity", "v2"),
        ],
        &Store::default(),
    )
    .await?;
    assert_eq!(
        io.abandoned,
        [("orchestration".into(), 1), ("activity".into(), 2)]
    );
    assert_eq!(io.executions, 0);
    assert!(io.activities.is_empty() && io.orchestrations.is_empty());
    Ok(())
}

#[tokio::test]
async fn wildcard_orchestrations_leave_named_activity_routing_intact() -> Result<()> {
    let registry = Registry {
        orchestrations: &[("*", "")],
        activities: &[("Mine", "")],
        ..Default::default()
    };
    let worker = Admission::new(
        WorkerOptions {
            selection: Selection::Automatic,
            ..Default::default()
        },
        registry,
        None,
    )?;
    let mut io = Sidecar::default();
    drive(
        &worker,
        &mut io,
        vec![activity("Other", "")],
        &Store::default(),
    )
    .await?;
    assert!(io.subscription.unwrap().work_item_filters.is_none());
    assert_eq!(io.abandoned, [("activity".into(), 1)]);
    assert!(io.activities.is_empty());
    Ok(())
}

#[tokio::test]
async fn wildcard_automatic_and_unrestricted_workers_return_the_same_failure() -> Result<()> {
    for orchestration_kind in [false, true] {
        for strict_fail in [false, true] {
            let mut tasks = vec![("*", ""), ("named", "1.0")];
            if strict_fail {
                tasks.push(("named", "2.0"));
            }
            let registry = if orchestration_kind {
                Registry {
                    orchestrations: &tasks,
                    ..Default::default()
                }
            } else {
                Registry {
                    activities: &tasks,
                    ..Default::default()
                }
            };
            let mut failures = Vec::new();
            for selection in [Selection::Unrestricted, Selection::Automatic] {
                let worker = Admission::new(
                    WorkerOptions {
                        selection,
                        ..Default::default()
                    },
                    registry,
                    strict_fail.then_some(strict(Mismatch::Fail)),
                )?;
                let item = if orchestration_kind {
                    orchestration(turn("named", "2.0"))
                } else {
                    activity("named", "2.0")
                };
                let mut io = Sidecar::default();
                drive(&worker, &mut io, vec![item], &Store::default()).await?;
                assert!(io.subscription.unwrap().work_item_filters.is_none());
                assert!(io.abandoned.is_empty());
                let details = if orchestration_kind {
                    assert_eq!(io.orchestrations.len(), 1);
                    let response = &io.orchestrations[0];
                    assert_eq!(response.completion_token, "orchestration-token");
                    let Some(Action::CompleteOrchestration(end)) =
                        &response.actions[0].orchestrator_action_type
                    else {
                        panic!("expected terminal action")
                    };
                    assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
                    end.failure_details.as_ref().unwrap()
                } else {
                    assert_eq!(io.activities.len(), 1);
                    assert_eq!(io.activities[0].completion_token, "activity-token");
                    io.activities[0].failure_details.as_ref().unwrap()
                };
                assert!(details.is_non_retriable);
                assert_eq!(
                    details.error_type,
                    if strict_fail {
                        "VersionMismatch"
                    } else if orchestration_kind {
                        "OrchestratorTaskNotFound"
                    } else {
                        "ActivityTaskNotFound"
                    }
                );
                failures.push(details.clone());
            }
            assert_eq!(failures[0], failures[1]);
        }
    }
    Ok(())
}

fn parameters(window: Option<prost_types::Duration>) -> OrchestratorEntityParameters {
    OrchestratorEntityParameters {
        entity_message_reorder_window: window,
    }
}
#[tokio::test]
async fn unsupported_reorder_windows_delay_abandonment_without_a_completion() -> Result<()> {
    for window in [
        None,
        Some(prost_types::Duration {
            seconds: -1,
            nanos: 0,
        }),
        Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        Some(prost_types::Duration {
            seconds: 1,
            nanos: -1,
        }),
    ] {
        let mut req = turn("orchestration", "");
        req.entity_parameters = Some(parameters(window));
        let mut io = Sidecar::default();
        let worker = Admission::new(WorkerOptions::default(), Registry::default(), None)?;
        drive(
            &worker,
            &mut io,
            vec![orchestration(req)],
            &Store::default(),
        )
        .await?;
        assert_eq!(io.abandoned, [("orchestration".into(), 1)]);
        assert!(io.orchestrations.is_empty());
        assert_eq!(io.waits, [Duration::from_secs(1)]);
    }
    Ok(())
}

#[tokio::test]
async fn reject_before_history_or_external_payload_reads() -> Result<()> {
    let store = Store::default();
    let codec = PayloadCodec::new(Some(&store), 1, 32)?;
    let raised = || {
        event(Event::EventRaised(EventRaisedEvent {
            name: "input".into(),
            input: Some(r#""large input""#.into()),
        }))
    };
    let mut resumed = turn("orchestration", "");
    resumed.past_events = std::mem::take(&mut resumed.new_events);
    resumed.new_events.push(raised());
    let mut streamed = turn("orchestration", "");
    streamed.requires_history_streaming = true;
    let mut unsupported = turn("orchestration", "");
    unsupported.entity_parameters = Some(parameters(Some(prost_types::Duration {
        seconds: 1,
        nanos: 0,
    })));
    let all = OrchestratorRequest {
        instance_id: "instance".into(),
        requires_history_streaming: true,
        new_events: vec![raised()],
        ..Default::default()
    };
    let strict_v1 = Some(strict(Mismatch::Reject));
    for (mut item, filters, version, delay) in [
        (
            orchestration(turn("orchestration", "2.0")),
            Filters::default(),
            strict_v1,
            1000,
        ),
        (orchestration(resumed), named(), None, 1),
        (orchestration(streamed), named(), None, 1),
        (orchestration(unsupported), Filters::default(), None, 1000),
        (
            orchestration(all),
            Filters {
                reject_orchestrations: true,
                ..Default::default()
            },
            None,
            1,
        ),
        (
            activity("activity", "2.0"),
            Filters::default(),
            strict_v1,
            1000,
        ),
        (activity("activity", ""), named(), None, 1),
    ] {
        let kind = match item.request.as_mut().unwrap() {
            Request::OrchestratorRequest(req) => {
                codec.externalize(req, Some("instance"))?;
                "orchestration"
            }
            Request::ActivityRequest(req) => {
                codec.externalize(req, Some("instance"))?;
                "activity"
            }
            _ => unreachable!(),
        };
        let mut options = explicit(filters);
        options.reconnect_ns = (1_000_000, 1_000_000);
        let reader = PayloadCodec::new(Some(&store), 16, 32)?;
        let worker = Admission::with_payloads(options, Registry::default(), version, &reader)?;
        let mut io = Sidecar::default();
        drive(&worker, &mut io, vec![item], &store).await?;
        assert_eq!(io.waits, [Duration::from_millis(delay)]);
        assert_eq!(io.abandoned, [(kind.into(), 1)]);
        assert!(io.orchestrations.is_empty() && io.activities.is_empty());
        assert_eq!(io.opened, 0);
        assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    }
    // Positive control for both the history and the storage probes.
    let mut io = Sidecar {
        history: vec![started("other", "")],
        ..Default::default()
    };
    let mut allowed = activity("allowed-activity", "v1");
    let Some(Request::ActivityRequest(req)) = allowed.request.as_mut() else {
        unreachable!()
    };
    codec.externalize(req, Some("instance"))?;
    let reader = PayloadCodec::new(Some(&store), 16, 32)?;
    let worker = Admission::with_payloads(explicit(named()), Registry::default(), None, &reader)?;
    let pending = orchestration(OrchestratorRequest {
        instance_id: "instance".into(),
        requires_history_streaming: true,
        new_events: vec![raised()],
        ..Default::default()
    });
    drive(&worker, &mut io, vec![pending, allowed], &store).await?;
    assert_eq!(io.opened, 1);
    assert_eq!(io.abandoned, [("orchestration".into(), 1)]);
    assert_eq!(io.activities.len(), 1);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn strict_rejection_waits_a_full_second_without_completing() -> Result<()> {
    let worker = Admission::new(
        WorkerOptions::default(),
        Registry::default(),
        Some(strict(Mismatch::Reject)),
    )?;
    let mut io = Sidecar {
        real_wait: true,
        ..Default::default()
    };
    let start = tokio::time::Instant::now();
    drive(
        &worker,
        &mut io,
        vec![activity("activity", "2.0")],
        &Store::default(),
    )
    .await?;
    assert_eq!(io.abandoned, [("activity".into(), 1)]);
    assert!(io.activities.is_empty());
    assert_eq!(io.waits, [Duration::from_secs(1)]);
    assert!(start.elapsed() >= Duration::from_millis(900));
    Ok(())
}

#[tokio::test]
async fn a_permanent_rejection_keeps_a_turn_whose_locks_it_cannot_release() -> Result<()> {
    let worker = Admission::new(
        WorkerOptions::default(),
        Registry::default(),
        Some(strict(Mismatch::Fail)),
    )?
    .with_limits(WorkerLimits::default().with_completion_bytes(65_536)?);
    let locked = |entities: usize, rewound: bool| {
        let mut request = turn("named", "2.0");
        request.past_events = vec![event(Event::EntityLockRequested(
            EntityLockRequestedEvent {
                critical_section_id: "section".into(),
                lock_set: (0..entities).map(|i| format!("@stock@{i}")).collect(),
                ..Default::default()
            },
        ))];
        if rewound {
            let ended = event(Event::ExecutionCompleted(Default::default()));
            request.past_events.push(ended);
            let rewind = event(Event::ExecutionRewound(Default::default()));
            request.new_events.push(rewind);
        }
        orchestration(request)
    };
    let mut io = Sidecar::default();
    // The worker continues after the item that it gives back. A rewind owns no old lock.
    let items = vec![locked(2000, false), locked(2, false), locked(2000, true)];
    drive(&worker, &mut io, items, &Store::default()).await?;
    let actions: Vec<_> = io.orchestrations.iter().map(|r| r.actions.len()).collect();
    assert_eq!(actions, [3, 1]);
    assert_eq!(io.abandoned, [("orchestration".into(), 1)]);
    assert_eq!(io.waits, [Duration::from_secs(1)]);
    Ok(())
}

#[tokio::test]
async fn missing_activity_lease_never_triggers_a_second_settlement() -> Result<()> {
    let worker = Admission::new(WorkerOptions::default(), Registry::default(), None)?;
    let mut io = Sidecar {
        expired: true,
        ..Default::default()
    };
    drive(
        &worker,
        &mut io,
        vec![activity("activity", "")],
        &Store::default(),
    )
    .await?;
    assert_eq!(io.activities.len(), 1);
    assert!(io.abandoned.is_empty());
    Ok(())
}

#[test]
fn reconnect_and_settlement_distinguish_local_limits_and_closing_channels() {
    for code in [
        Code::Cancelled,
        Code::DeadlineExceeded,
        Code::NotFound,
        Code::Unauthenticated,
        Code::PermissionDenied,
        Code::ResourceExhausted,
        Code::Aborted,
        Code::Internal,
        Code::Unavailable,
        Code::Unknown,
    ] {
        assert!(transient_worker_error(
            &StreamError::from(Status::new(code, "service")),
            RetryScope::Intake
        ));
    }
    assert!(!transient_worker_error(
        &StreamError::from(Status::invalid_argument("bad")),
        RetryScope::Intake
    ));
    for scope in [RetryScope::Intake, RetryScope::Settlement] {
        for message in [
            "grpc: received message larger than max",
            "trying to send message larger than max",
        ] {
            assert!(!transient_worker_error(
                &StreamError::from(Status::resource_exhausted(message)),
                scope
            ));
        }
        assert!(!transient_worker_error(&StreamError::Events(1), scope));
    }
    assert!(!transient_worker_error(
        &StreamError::from(Status::cancelled("grpc: the client connection is closing")),
        RetryScope::Intake
    ));
}

#[tokio::test]
async fn unavailable_retries_on_schedule_but_an_expired_lease_stops_immediately() -> Result<()> {
    let sub = WorkerOptions {
        retry_attempts: 4,
        retry_ns: (10_000_000, 40_000_000),
        ..Default::default()
    }
    .prepare(Registry::default())?;
    for code in [Code::Unavailable, Code::NotFound] {
        let mut calls = 0;
        let mut waits = Vec::new();
        let error = sub
            .retry_settlement(
                "test rpc",
                async || {
                    calls += 1;
                    Err::<(), _>(Status::new(code, "failed").into())
                },
                async |delay| waits.push(delay),
            )
            .await
            .unwrap_err();
        assert_eq!(error.downcast_ref::<Status>().unwrap().code(), code);
        if code == Code::Unavailable {
            assert!(
                error
                    .to_string()
                    .contains("test rpc failed after 4 attempts")
            );
            assert_eq!(calls, 4);
            assert_eq!(waits, [10, 20, 40].map(Duration::from_millis));
        } else {
            assert!(error.to_string().contains("non-retryable"));
            assert_eq!(calls, 1);
            assert!(waits.is_empty());
            assert!(lease_expired(&error));
        }
    }
    Ok(())
}

#[tokio::test]
async fn completion_channels_validate_budget_and_borrowed_isolation_before_dialing() -> Result<()> {
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    let intake_owner = Lease::new(&endpoint, false);
    let other_owner = Lease::new(&endpoint, false);
    let intake = intake_owner.channel();
    let other = other_owner.channel();
    let alias = other.clone();
    for (channels, budget, expected) in [
        (vec![], None, "between 1 and 8"),
        (vec![None], None, "is nil"),
        (vec![Some(&intake)], None, "separate from intake"),
        (vec![Some(&other), Some(&alias)], None, "must be distinct"),
        (vec![Some(&other)], Some(3), "budget must match"),
    ] {
        let error = CompletionChannels::borrowed(&intake, &channels, budget)
            .err()
            .unwrap();
        assert!(error.to_string().contains(expected), "{error}");
    }
    let error = CompletionChannels::from_factory(1, &[&other], async || panic!("unexpected dial"))
        .await
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("owning worker factories cannot use")
    );
    assert_eq!(intake_owner.count(), 0);
    assert_eq!(other_owner.count(), 0);
    let mut pool = CompletionChannels::borrowed(&intake, &[Some(&other)], Some(1))?;
    assert!(pool.next_completion().same_connection(&other));
    assert!(pool.intake().same_connection(&intake));
    Ok(())
}

async fn invalid_factory_options_do_not_dial() {
    for budget in [-1, 0, 9] {
        let error =
            CompletionChannels::from_factory(budget, &[], async || panic!("invalid budget dialed"))
                .await
                .err()
                .unwrap();
        assert!(error.to_string().contains("between 1 and 8"));
    }
}

#[tokio::test]
async fn round_robin_stays_off_intake_and_factory_aliases_fail() -> Result<()> {
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    let intake = WorkerChannel::lazy(&endpoint);
    let mut channels = vec![];
    let mut pool = CompletionChannels::from_factory(3, &[], async || {
        let channel = WorkerChannel::lazy(&endpoint);
        channels.push(channel.clone());
        Ok(channel)
    })
    .await?;
    assert_eq!(channels.len(), 4);
    assert!(pool.intake().same_connection(&channels[0]));
    for expected in [1, 2, 3, 1] {
        assert!(pool.next_completion().same_connection(&channels[expected]));
    }
    let error = CompletionChannels::from_factory(3, &[], async || Ok(intake.clone()))
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("separate from intake"));
    Ok(())
}

#[tokio::test]
async fn heartbeat_and_unrestricted_activity_keep_concurrency_and_completion_token() -> Result<()> {
    let mut options = explicit(Filters {
        named: WorkItemFilters {
            entities: vec![EntityFilter::new("Counter")?],
            ..Default::default()
        },
        ..Default::default()
    });
    options.orchestrations = 2;
    options.activities = 3;
    options.entities = 4;
    let worker = Admission::new(options, Registry::default(), None)?;
    let mut io = Sidecar::default();
    let ping = WorkItem {
        request: Some(Request::HealthPing(HealthPing::default())),
        ..Default::default()
    };
    drive(
        &worker,
        &mut io,
        vec![ping, activity("activity", "")],
        &Store::default(),
    )
    .await?;
    let request = io.subscription.unwrap();
    assert_eq!(request.max_concurrent_orchestration_work_items, 2);
    assert_eq!(request.max_concurrent_activity_work_items, 3);
    assert_eq!(request.max_concurrent_entity_work_items, 4);
    assert!(request.work_item_filters.is_none());
    assert_eq!(
        request.capabilities,
        [WorkerCapability::HistoryStreaming as i32]
    );
    assert_eq!(io.activities.len(), 1);
    assert_eq!(io.activities[0].completion_token, "activity-token");
    assert!(io.abandoned.is_empty());
    Ok(())
}

fn streamed() -> WorkItem {
    orchestration(OrchestratorRequest {
        instance_id: "instance".into(),
        new_events: vec![HistoryEvent {
            event_id: 2,
            ..Default::default()
        }],
        requires_history_streaming: true,
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn silence_and_event_limit_return_the_streamed_lease_before_execution() -> Result<()> {
    for silent in [true, false] {
        let options = WorkerOptions {
            idle_ns: 20_000_000,
            retry_ns: (1_000_000, 5_000_000),
            ..Default::default()
        };
        let worker = Admission::new(options, Registry::default(), None)?
            .with_limits(WorkerLimits::default().with_max_events(1)?);
        let mut io = Sidecar {
            silent,
            history: vec![
                HistoryEvent {
                    event_id: 1,
                    ..Default::default()
                },
                HistoryEvent {
                    event_id: 2,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        drive(&worker, &mut io, vec![streamed()], &Store::default()).await?;
        assert_eq!(io.opened, 1);
        assert_eq!(io.executions, 0);
        assert_eq!(io.abandoned.len(), 1);
        assert_eq!(io.abandoned[0].0, "orchestration");
        if !silent {
            assert_eq!(io.waits, [Duration::from_millis(5)]);
        }
    }
    Ok(())
}

#[tokio::test]
async fn streamed_turn_keeps_new_events_separate_and_settles_the_original_lease() -> Result<()> {
    let worker = Admission::new(WorkerOptions::default(), Registry::default(), None)?;
    let mut io = Sidecar {
        history: vec![HistoryEvent {
            event_id: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let (run, handle) = worker_run();
    io.incoming.push(streamed());
    worker
        .run(
            &mut io,
            "worker",
            run,
            async |item| {
                let Some(Request::OrchestratorRequest(req)) = item.request else {
                    bail!("expected orchestration")
                };
                assert_eq!(
                    req.past_events,
                    [HistoryEvent {
                        event_id: 1,
                        ..Default::default()
                    }]
                );
                assert_eq!(
                    req.new_events,
                    [HistoryEvent {
                        event_id: 2,
                        ..Default::default()
                    }]
                );
                Ok(Settlement::Orchestration(OrchestratorResponse {
                    instance_id: req.instance_id,
                    ..Default::default()
                }))
            },
            |outcome| {
                assert_eq!(outcome, Outcome::Executed);
                false
            },
        )
        .await?;
    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    assert_eq!(io.orchestrations.len(), 1);
    assert_eq!(io.orchestrations[0].completion_token, "orchestration-token");
    Ok(())
}

#[derive(Debug)]
struct FactoryFailure;
impl std::fmt::Display for FactoryFailure {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("completion factory failed")
    }
}
impl std::error::Error for FactoryFailure {}

struct Lease {
    channel: Mutex<Option<WorkerChannel>>,
    calls: AtomicUsize,
    fail: bool,
}
impl Lease {
    fn new(endpoint: &Endpoint, fail: bool) -> Arc<Self> {
        Arc::new(Self {
            channel: Mutex::new(Some(WorkerChannel::lazy(endpoint))),
            calls: AtomicUsize::new(0),
            fail,
        })
    }
    fn channel(&self) -> WorkerChannel {
        self.channel.lock().unwrap().as_ref().unwrap().clone()
    }
    fn count(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}
impl ChannelOwner for Lease {
    fn close(&self) -> Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.channel.lock().unwrap().take();
        if self.fail {
            return Err(FactoryFailure.into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn partial_factory_failure_releases_only_acquired_owners() {
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    for fault in ["factory", "missing", "borrowed", "cancelled"] {
        let leases = [
            Lease::new(&endpoint, false),
            Lease::new(&endpoint, false),
            Lease::new(&endpoint, false),
        ];
        let borrowed = Lease::new(&endpoint, false);
        let mut calls = 0;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let mut cancel = Some(sender);
        let result = OwnedChannels::acquire_until(
            3,
            async || {
                let index = calls;
                calls += 1;
                let lease = &leases[index];
                let mut allocation = ChannelAllocation {
                    channel: Ok(Some(lease.channel())),
                    owner: Some(lease.clone()),
                };
                if index == 2 {
                    match fault {
                        "factory" => allocation.channel = Err(FactoryFailure.into()),
                        "missing" => allocation.channel = Ok(None),
                        "borrowed" => {
                            allocation.channel = Ok(Some(borrowed.channel()));
                            allocation.owner = None;
                        }
                        "cancelled" => cancel.take().unwrap().send(()).unwrap(),
                        _ => unreachable!(),
                    }
                }
                allocation
            },
            async {
                receiver.await.unwrap();
            },
        )
        .await;
        let error = result.err().unwrap();
        assert_eq!(calls, 3);
        assert_eq!(borrowed.count(), 0);
        assert_eq!(leases[0].count(), 1);
        assert_eq!(leases[1].count(), 1);
        assert_eq!(leases[2].count(), usize::from(fault != "borrowed"));
        match fault {
            "factory" => assert!(error.is::<FactoryFailure>()),
            "cancelled" => assert_eq!(
                error.downcast_ref::<Status>().unwrap().code(),
                Code::Cancelled
            ),
            "missing" => assert!(error.to_string().contains("nil connection")),
            "borrowed" => assert!(
                error
                    .to_string()
                    .contains("require a factory that returns a closer")
            ),
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn duplicate_factory_transport_or_owner_rolls_back_only_once() {
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    for shared_transport in [true, false] {
        let lease = Lease::new(&endpoint, false);
        let result = OwnedChannels::acquire(3, async || ChannelAllocation {
            channel: Ok(Some(if shared_transport {
                lease.channel()
            } else {
                WorkerChannel::lazy(&endpoint)
            })),
            owner: Some(lease.clone()),
        })
        .await;
        let error = result.err().unwrap();
        assert!(
            error.to_string().contains(if shared_transport {
                "separate from intake"
            } else {
                "distinct ownership closers"
            }),
            "{error}"
        );
        assert_eq!(lease.count(), 1);
    }
}

#[tokio::test]
async fn close_reports_the_original_error_twice_and_releases_each_channel_once() -> Result<()> {
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    let mut leases = Vec::new();
    let mut group = OwnedChannels::acquire(3, async || {
        let owner = Lease::new(&endpoint, leases.is_empty());
        leases.push(owner.clone());
        ChannelAllocation {
            channel: Ok(Some(owner.channel())),
            owner: Some(owner),
        }
    })
    .await?;
    assert_eq!(leases.len(), 4);
    assert!(
        group
            .channels()
            .unwrap()
            .intake()
            .same_connection(&leases[0].channel())
    );
    for _ in 0..2 {
        let error = group.close().unwrap_err();
        assert!(error.is::<FactoryFailure>());
        assert!(group.channels().is_none());
    }
    drop(group);
    for lease in leases {
        assert_eq!(lease.count(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn absent_intake_owner_and_unbacked_completion_budget_fail_before_use() {
    invalid_factory_options_do_not_dial().await;
    let endpoint = Endpoint::from_static("http://127.0.0.1:1");
    let borrowed = Lease::new(&endpoint, false);
    let error = CompletionChannels::borrowed(&borrowed.channel(), &[], Some(3))
        .err()
        .unwrap();
    assert!(error.to_string().contains("require separate connections"));
    let error = OwnedChannels::acquire(1, async || ChannelAllocation {
        channel: Ok(Some(borrowed.channel())),
        owner: None,
    })
    .await
    .err()
    .unwrap();
    assert!(
        error
            .to_string()
            .contains("require a factory that returns a closer")
    );
    assert_eq!(borrowed.count(), 0);
}

#[tokio::test]
async fn hello_denial_ends_the_run_before_intake() -> Result<()> {
    let worker = Admission::new(WorkerOptions::default(), Registry::default(), None)?;
    let (run, handle) = worker_run();
    let mut io = Sidecar {
        forbidden: true,
        ..Default::default()
    };
    let error = worker
        .run(
            &mut io,
            "worker",
            run,
            async |_| bail!("unexpected delivery"),
            |_| true,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Hello"));
    assert_eq!(
        error.downcast_ref::<Status>().unwrap().code(),
        Code::PermissionDenied
    );
    assert_eq!(handle.wait().await, WorkerExit::Failed);
    assert!(io.subscription.is_none());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_activity_slot_waits_for_handler_release_in_delivery_order() -> Result<()> {
    let worker = Admission::new(
        WorkerOptions {
            activities: 1,
            ..Default::default()
        },
        Registry::default(),
        None,
    )?;
    let mut io = Sidecar::default();
    for id in [1, 2] {
        let mut item = activity("activity", "");
        let Some(Request::ActivityRequest(req)) = &mut item.request else {
            unreachable!()
        };
        req.task_id = id;
        io.incoming.push(item);
    }
    let (run, handle) = worker_run();
    let (started, mut next) = tokio::sync::mpsc::channel(2);
    let (release, mut permit) = tokio::sync::mpsc::channel(2);
    let owner = worker.run(
        &mut io,
        "worker",
        run,
        async |item| {
            let Some(Request::ActivityRequest(req)) = item.request else {
                bail!("unexpected task")
            };
            started.send(req.task_id).await?;
            permit.recv().await.unwrap();
            Ok(Settlement::Activity(ActivityResponse {
                task_id: req.task_id,
                ..Default::default()
            }))
        },
        |_| true,
    );
    let coordinator = async {
        assert_eq!(next.recv().await, Some(1));
        assert!(
            tokio::time::timeout(Duration::from_millis(25), next.recv())
                .await
                .is_err()
        );
        release.send(()).await.unwrap();
        assert_eq!(next.recv().await, Some(2));
        release.send(()).await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(owner, coordinator)
    })
    .await?;
    result?;
    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    assert_eq!(io.activities.len(), 2);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn malformed_entity_signal_retries_abandonment_then_processes_valid_work() -> Result<()> {
    let worker = Admission::new(
        WorkerOptions {
            retry_attempts: 3,
            retry_ns: (1_000_000, 5_000_000),
            ..Default::default()
        },
        Registry::default(),
        None,
    )?;
    let signal = |id: &str, token: &str| WorkItem {
        completion_token: token.into(),
        request: Some(Request::EntityRequestV2(EntityRequest {
            instance_id: "@counter@key".into(),
            operation_requests: vec![event(Event::EntityOperationSignaled(
                EntityOperationSignaledEvent {
                    request_id: id.into(),
                    operation: "add".into(),
                    ..Default::default()
                },
            ))],
            ..Default::default()
        })),
    };
    let mut registry = durabletask::entity_dispatch::EntityRegistry::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded = calls.clone();
    registry.register("counter", move |_| {
        recorded.fetch_add(1, Ordering::Relaxed);
        Ok(Some(1))
    })?;
    let mut io = Sidecar {
        incoming: vec![
            signal("not-a-guid", "entity-token"),
            signal("cf5b2c55-83cc-429c-a589-ce377ba6b821", "valid-token"),
        ],
        abandon_failures: 2,
        ..Default::default()
    };
    let (run, handle) = worker_run();
    worker
        .run(
            &mut io,
            "worker",
            run,
            async |item| Settlement::execute_entity(item, &registry),
            |_| true,
        )
        .await?;
    assert_eq!(handle.shutdown().await, WorkerExit::Drained);
    assert_eq!(io.abandoned.len(), 3);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(io.entities.len(), 1);
    assert_eq!(io.entities[0].completion_token, "valid-token");
    Ok(())
}

#[tokio::test]
async fn strict_system_exceptions_survive_subscription_and_dispatch() -> Result<()> {
    for selection in [Selection::Automatic, Selection::Unrestricted] {
        let mut options = WorkerOptions {
            selection,
            ..Default::default()
        };
        options.policy.allow_orchestrations(&["system"])?;
        options.policy.allow_activities(&["maintenance"])?;
        let tasks = &[("system", ""), ("maintenance", "")];
        let registry = Registry {
            orchestrations: tasks,
            activities: tasks,
            ..Default::default()
        };
        let worker = Admission::new(options, registry, Some(strict(Mismatch::Fail)))?;
        let mut io = Sidecar::default();
        for item in [
            orchestration(turn("System", "")),
            activity("Maintenance", ""),
        ] {
            let outcome = worker
                .dispatch(&mut io, item, async |item| match item.request {
                    Some(Request::OrchestratorRequest(req)) => {
                        Ok(Settlement::Orchestration(OrchestratorResponse {
                            instance_id: req.instance_id,
                            ..Default::default()
                        }))
                    }
                    Some(Request::ActivityRequest(req)) => {
                        Ok(Settlement::Activity(ActivityResponse {
                            task_id: req.task_id,
                            ..Default::default()
                        }))
                    }
                    _ => bail!("wrong work kind"),
                })
                .await?;
            assert_eq!(outcome, Outcome::Executed);
        }
        for item in [
            activity("system", ""),
            orchestration(turn("maintenance", "")),
            activity("maintenance", "2.0"),
        ] {
            let outcome = worker
                .dispatch(&mut io, item, async |_| bail!("unexpected admission"))
                .await?;
            assert!(matches!(outcome, Outcome::Abandoned | Outcome::Failed));
        }
    }
    Ok(())
}

#[tokio::test]
async fn python_schedule_worker_selects_operations_by_name_at_every_version() -> Result<()> {
    use durabletask::{
        Workflow,
        python_schedules::{ScheduleOperation, ScheduleWorker},
    };
    let mut worker = ScheduleWorker::default();
    worker.configure_scheduled_tasks()?;
    worker.start()?;
    let operation = |name: &str, version: Option<&str>, action: &str| {
        let mut request = turn(name, "");
        let Some(Event::ExecutionStarted(start)) = &mut request.new_events[1].event_type else {
            panic!("missing start")
        };
        start.version = version.map(str::to_owned);
        start.input = Some(format!(
            r#"{{"entity_id":"@schedule@daily","operation_name":"{action}"}}"#
        ));
        request.entity_parameters = Some(OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        });
        orchestration(request)
    };
    let versions = [None, Some(""), Some("1.0"), Some("2.0-preview")];
    let mut incoming: Vec<_> = versions
        .iter()
        .map(|&version| operation(ScheduleOperation::NAME, version, "pause_schedule"))
        .collect();
    incoming.extend([
        operation(ScheduleOperation::NAME, Some("1.0"), "run_schedule"),
        operation(
            "Execute_Schedule_Operation_Orchestrator",
            Some("2.0"),
            "pause_schedule",
        ),
        operation("other", None, "pause_schedule"),
        operation("other", Some("1.0"), "pause_schedule"),
        activity("other", ""),
        WorkItem {
            completion_token: "entity-token".into(),
            request: Some(Request::EntityRequestV2(EntityRequest {
                instance_id: "@other@key".into(),
                ..Default::default()
            })),
        },
    ]);
    let mut io = Sidecar {
        incoming,
        ..Default::default()
    };
    let (run, _handle) = worker_run();
    worker.run(&mut io, "schedule", run).await?;
    let filters = io.subscription.unwrap().work_item_filters.unwrap();
    assert_eq!(
        filters.orchestrations,
        [OrchestrationFilter::new(ScheduleOperation::NAME, &[])]
    );
    let (malformed, accepted) = io.orchestrations.split_last().unwrap();
    assert_eq!(accepted.len(), versions.len());
    for response in accepted {
        assert_eq!(response.completion_token, "orchestration-token");
        assert!(
            matches!(
                response.actions.as_slice(),
                [OrchestratorAction {
                    orchestrator_action_type: Some(Action::SendEntityMessage(_)),
                    ..
                }]
            ),
            "{:?}",
            response.actions
        );
    }
    let [
        OrchestratorAction {
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
            ..
        },
    ] = malformed.actions.as_slice()
    else {
        panic!("unexpected actions {:?}", malformed.actions)
    };
    assert_eq!(end.orchestration_status, OrchestrationStatus::Failed as i32);
    assert!(
        end.failure_details
            .as_ref()
            .unwrap()
            .error_message
            .contains("unsupported client mutation")
    );
    let abandoned: Vec<_> = io.abandoned.iter().map(|(kind, _)| kind.as_str()).collect();
    assert_eq!(
        abandoned,
        [
            "orchestration",
            "orchestration",
            "orchestration",
            "activity",
            "entity"
        ]
    );
    assert!(io.activities.is_empty() && io.entities.is_empty());
    Ok(())
}

// Invalid input must not block later calls. Invalid output, signals or state
// must not commit a write or leak a queued action. Factory errors need backoff.
fn registry_entity_item(inputs: &[&str]) -> WorkItem {
    WorkItem {
        completion_token: "entity-token".into(),
        request: Some(Request::EntityRequestV2(EntityRequest {
            instance_id: "@counter@key".into(),
            entity_state: Some("#1".into()),
            operation_requests: inputs
                .iter()
                .enumerate()
                .map(|(i, input)| {
                    event(Event::EntityOperationSignaled(
                        EntityOperationSignaledEvent {
                            request_id: format!("cf5b2c55-83cc-429c-a589-{i:012}"),
                            operation: "add".into(),
                            input: Some((*input).into()),
                            ..Default::default()
                        },
                    ))
                })
                .collect(),
            ..Default::default()
        })),
    }
}

mod entity_conversion {
    use super::*;
    use anyhow::Context;
    use durabletask::{
        python_codec::{DataConverter, Decoded},
        scheduler_client::RegistryWorker,
        task_registry::TaskRegistry,
    };
    use serde_json::{Value, json};
    struct Number;
    impl DataConverter<Value> for Number {
        fn serialize(&self, value: Option<&Value>) -> Result<Option<String>> {
            Ok(Some(format!(
                "#{}",
                value.and_then(Value::as_i64).context("private value")?
            )))
        }
        fn deserialize(&self, wire: Option<&str>) -> Result<Decoded<Value>> {
            if wire == Some("panic") {
                panic!("private value");
            }
            self.coerce(json!(
                wire.and_then(|s| s.strip_prefix('#'))
                    .context("private value")?
                    .parse::<i64>()?
            ))
        }
        fn coerce(&self, v: Value) -> Result<Decoded<Value>> {
            Ok(Decoded::Typed(v))
        }
    }
    #[tokio::test]
    async fn registry_entity_conversion_rolls_back_only_the_failed_operation() -> Result<()> {
        let mut tasks = TaskRegistry::default();
        tasks.entities.register("counter", |ctx| {
            let n = ctx.input::<i64>()?;
            let sum = ctx.state::<i64>()?.unwrap() + n;
            ctx.set_state(&sum)?;
            let id = ctx.id().clone();
            ctx.signal(
                &id,
                "record",
                Some(if n == 3 { json!("bad") } else { json!(sum) }),
                None,
            )?;
            if n == 5 {
                ctx.set_state("bad")?;
            }
            Ok(Some(if n == 4 { json!("bad") } else { json!(sum) }))
        })?;
        let mut io = Sidecar {
            incoming: vec![registry_entity_item(&[
                "#2", "invalid", "#3", "#4", "#5", "#6",
            ])],
            ..Default::default()
        };
        let (run, _handle) = worker_run();
        RegistryWorker::new(&tasks)
            .with_data_converter(&Number)
            .run(&mut io, "worker", WorkerOptions::default(), run, |_| false)
            .await?;
        assert!(io.abandoned.is_empty());
        let batch = &io.entities[0];
        assert_eq!(batch.entity_state.as_deref(), Some("#9"));
        assert_eq!(batch.results.len(), 6);
        assert_eq!(batch.operation_infos.len(), 6);
        for (i, result) in batch.results.iter().enumerate() {
            match result.result_type.as_ref().unwrap() {
                operation_result::ResultType::Success(s) if i == 0 || i == 5 => {
                    assert_eq!(s.result.as_deref(), Some(if i == 0 { "#3" } else { "#9" }))
                }
                operation_result::ResultType::Failure(f) if (1..5).contains(&i) => {
                    let details = f.failure_details.as_ref().unwrap();
                    assert!(details.is_non_retriable);
                    assert!(!details.error_message.contains("private value"));
                }
                _ => panic!("unexpected result {i}"),
            }
        }
        assert_eq!(batch.actions.len(), 2);
        for (action, expected) in batch.actions.iter().zip(["#3", "#9"]) {
            let Some(operation_action::OperationActionType::SendSignal(s)) =
                &action.operation_action_type
            else {
                panic!()
            };
            assert_eq!(s.input.as_deref(), Some(expected));
        }
        Ok(())
    }

    // A stored value can outlive its converter. Only readers should fail.
    // A failed read must preserve the wire value and the caller's route.
    #[tokio::test]
    async fn registry_entity_unreadable_state_can_be_repaired() -> Result<()> {
        // A second JSON decoder must never accept rejected wire data as state.
        struct Json;
        impl durabletask::python_dispatch::EntityStateDecoder for Json {
            fn decode<T: serde::de::DeserializeOwned>(&self, raw: &str) -> Result<T> {
                Ok(serde_json::from_str(raw)?)
            }
        }
        let mut tasks = TaskRegistry::default();
        tasks
            .entities
            .register("counter", |ctx| match ctx.operation() {
                "read" => ctx.state::<i64>(),
                "custom" => ctx.state_with::<i64>(&Json),
                "typed" => durabletask::typed_conversion::read_state::<i64>(
                    ctx,
                    &durabletask::python_codec::JsonDataConverter,
                ),
                "ignore" => {
                    anyhow::ensure!(ctx.has_state());
                    Ok(Some(7))
                }
                "overwrite" => {
                    ctx.set_state(&42)?;
                    ctx.state::<i64>()
                }
                "delete" => {
                    ctx.delete_state();
                    ctx.state::<i64>()
                }
                _ => bail!("unexpected operation"),
            })?;
        for (wire, reader) in [
            ("invalid", "read"),
            ("panic", "read"),
            ("17", "custom"),
            ("17", "typed"),
        ] {
            for repair in [None, Some("overwrite"), Some("delete")] {
                let mut item = registry_entity_item(&[]);
                let Some(Request::EntityRequestV2(req)) = &mut item.request else {
                    unreachable!()
                };
                req.entity_state = Some(wire.into());
                let mut operations = vec![reader];
                if let Some(op) = repair {
                    operations.extend(["ignore", op, reader]);
                }
                req.operation_requests = operations
                    .iter()
                    .enumerate()
                    .map(|(i, op)| {
                        event(Event::EntityOperationCalled(EntityOperationCalledEvent {
                            request_id: format!("cf5b2c55-83cc-429c-a589-{i:012}"),
                            parent_instance_id: Some(format!("caller-{i}")),
                            operation: (*op).into(),
                            ..Default::default()
                        }))
                    })
                    .collect();
                let mut io = Sidecar {
                    incoming: vec![item],
                    ..Default::default()
                };
                let (run, _handle) = worker_run();
                RegistryWorker::new(&tasks)
                    .with_data_converter(&Number)
                    .run(&mut io, "worker", WorkerOptions::default(), run, |_| false)
                    .await?;
                assert!(io.abandoned.is_empty() && io.waits.is_empty());
                let batch = &io.entities[0];
                assert_eq!(batch.results.len(), operations.len());
                assert_eq!(
                    batch.operation_infos[0]
                        .response_destination
                        .as_ref()
                        .unwrap()
                        .instance_id,
                    "caller-0"
                );
                let Some(operation_result::ResultType::Failure(f)) = &batch.results[0].result_type
                else {
                    panic!("read should fail")
                };
                let details = f.failure_details.as_ref().unwrap();
                assert!(details.is_non_retriable);
                assert_eq!(details.error_type, "EntityConversionFailure");
                assert!(!details.error_message.contains("private value"));
                let expected = match repair {
                    None => Some(wire),
                    Some("overwrite") => Some("#42"),
                    _ => None,
                };
                assert_eq!(batch.entity_state.as_deref(), expected);
                for (result, value) in
                    batch
                        .results
                        .iter()
                        .skip(1)
                        .zip([Some("#7"), expected, expected])
                {
                    let Some(operation_result::ResultType::Success(s)) = &result.result_type else {
                        panic!("repair failed")
                    };
                    assert_eq!(s.result.as_deref(), value);
                }
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn registry_entity_factory_failure_paces_abandonment() -> Result<()> {
    use durabletask::{scheduler_client::RegistryWorker, task_registry::TaskRegistry};
    let mut tasks = TaskRegistry::default();
    tasks
        .entities
        .register_factory("counter", |_| bail!("factory failed"))?;
    let mut io = Sidecar {
        incoming: vec![registry_entity_item(&["1"])],
        ..Default::default()
    };
    let (run, _handle) = worker_run();
    RegistryWorker::new(&tasks)
        .run(&mut io, "worker", WorkerOptions::default(), run, |_| false)
        .await?;
    assert_eq!(io.abandoned.len(), 1);
    assert_eq!(io.waits, [Duration::from_secs(1)]);
    Ok(())
}
