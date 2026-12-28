//! Automatic resolution at the client, dispatch and completion boundaries.

use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use durabletask::{
    Context, EntityId, HistoryError, HistoryQuery, OrchestrationQuery, Workflow,
    payload::{
        AsyncPayloadStore, MemoryStore, Payload, PayloadCodec, PayloadError, PayloadPolicy,
        PayloadStore, StorageFormat, read_with,
    },
    streamed_history::{HistoryStream, WorkerLimits},
    task_cancel::Scopes,
    user_tags,
    wire::{
        history_event::EventType as Event, operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Entity, *,
    },
};
use prost::Message;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Default)]
struct Fake {
    values: Mutex<Vec<Vec<u8>>>,
    reads: AtomicUsize,
    failure: Option<Arc<io::Error>>,
    cancel: bool,
    reject_upload: bool,
}

impl PayloadPolicy for Fake {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
    fn recognizes(&self, token: &str) -> bool {
        token.starts_with("fake://")
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        token
            .strip_prefix("fake://")
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&id| id > 0)
            .map(|_| ())
            .ok_or(PayloadError::InvalidReference)
    }
}

impl PayloadStore for Fake {
    fn upload(&self, payload: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        if self.reject_upload {
            return Err(PayloadError::Store(Arc::new(io::Error::other(
                "unavailable",
            ))));
        }
        let mut values = self.values.lock().unwrap();
        values.push(payload.to_vec());
        Ok(format!("fake://{}", values.len()))
    }

    fn download(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.cancel {
            return Err(PayloadError::Cancelled(Arc::new(io::Error::other(
                "cancelled",
            ))));
        }
        if let Some(cause) = &self.failure {
            return Err(PayloadError::Store(cause.clone()));
        }
        let values = self.values.lock().unwrap();
        let data = if let Some(id) = token.strip_prefix("fake://") {
            values.get(id.parse::<usize>().unwrap() - 1)
        } else {
            values.first()
        }
        .ok_or(PayloadError::InvalidReference)?;
        assert!(data.len() <= limit);
        Ok(data.clone())
    }
}

impl AsyncPayloadStore for Fake {
    async fn upload_async(&self, data: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        self.upload(data, id)
    }

    async fn download_async(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.download(token, limit)
    }
}

fn reference(value: &str) -> Option<String> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let mut field = Some(value.to_owned());
    codec.externalize(&mut field, None).unwrap();
    assert_ne!(field.as_deref(), Some(value));
    field
}

#[test]
fn capability_tracks_enabled_storage_without_changing_concurrency_or_other_flags() {
    let mut subscription = GetWorkItemsRequest {
        max_concurrent_orchestration_work_items: 10,
        max_concurrent_activity_work_items: 10,
        ..Default::default()
    };
    let disabled = PayloadCodec::disabled();
    disabled.configure_worker(&mut subscription);
    assert!(subscription.capabilities.is_empty());
    let store = MemoryStore::default();
    let enabled = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    enabled.configure_worker(&mut subscription);
    assert_eq!(
        subscription.capabilities,
        [WorkerCapability::LargePayloads as i32]
    );
    subscription
        .capabilities
        .push(WorkerCapability::HistoryStreaming as i32);
    enabled.configure_worker(&mut subscription);
    assert_eq!(subscription.capabilities.len(), 2);
    disabled.configure_worker(&mut subscription);
    assert_eq!(
        subscription.capabilities,
        [WorkerCapability::HistoryStreaming as i32]
    );
    assert_eq!(subscription.max_concurrent_activity_work_items, 10);
    assert_eq!(subscription.max_concurrent_orchestration_work_items, 10);
}

#[tokio::test]
async fn filtering_precedes_all_reference_reads_for_each_status_field() -> Result<()> {
    let tags = |key: &str, value: &str| HashMap::from([(key.to_owned(), value.to_owned())]);
    for (rejected, matching, wanted) in [
        (
            tags("group", "other"),
            tags("group", "wanted"),
            tags("group", "wanted"),
        ),
        (
            tags("__durabletask.tags.group", "other"),
            tags("__durabletask.tags.group", "wanted"),
            tags("group", "wanted"),
        ),
        (
            tags("__durabletask.context.field.group", "wanted"),
            tags("group", "wanted"),
            tags("group", "wanted"),
        ),
        (HashMap::new(), tags("flag", ""), tags("flag", "")),
    ] {
        for unreadable in [
            "rejected row",
            "matching input",
            "matching output",
            "matching status",
        ] {
            let cause = Arc::new(io::Error::other("unreadable query payload"));
            let store = Fake {
                failure: Some(cause.clone()),
                ..Default::default()
            };
            let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
            let token = reference(r#""external""#);
            let rejected = OrchestrationState {
                instance_id: "rejected".into(),
                tags: rejected.clone(),
                input: token.clone(),
                output: token.clone(),
                custom_status: token.clone(),
                ..Default::default()
            };
            let mut row = OrchestrationState {
                instance_id: "matching".into(),
                tags: matching.clone(),
                input: Some(r#""input""#.into()),
                output: Some(r#""output""#.into()),
                custom_status: Some(r#""status""#.into()),
                ..Default::default()
            };
            match unreadable {
                "matching input" => row.input = token,
                "matching output" => row.output = token,
                "matching status" => row.custom_status = token,
                _ => {}
            }
            let query = OrchestrationQuery {
                page_size: 2,
                tags: wanted.clone(),
                fetch_inputs_and_outputs: true,
                ..Default::default()
            };
            let mut pages = vec![QueryInstancesResponse {
                orchestration_state: vec![rejected, row],
                continuation_token: None,
            }];
            let result = codec
                .query_with(&query, async |body| {
                    let sent = body.query.unwrap();
                    assert!(sent.fetch_inputs_and_outputs);
                    assert_eq!(sent.max_instance_count, 2);
                    Ok(pages.pop().unwrap())
                })
                .await;
            assert!(pages.is_empty());
            if unreadable == "rejected row" {
                let page = result?;
                assert_eq!(store.reads.load(Ordering::Relaxed), 0);
                assert_eq!(page.orchestration_state.len(), 1);
                assert!(page.continuation_token.is_none());
                let state = &page.orchestration_state[0];
                assert_eq!(state.instance_id, "matching");
                assert_eq!(user_tags(&state.tags), wanted);
                assert_eq!(state.input.as_deref(), Some(r#""input""#));
                assert_eq!(state.output.as_deref(), Some(r#""output""#));
                assert_eq!(state.custom_status.as_deref(), Some(r#""status""#));
            } else {
                let err = result.unwrap_err().downcast::<PayloadError>().unwrap();
                let PayloadError::Store(source) = err else {
                    panic!("wrong error")
                };
                assert!(std::ptr::eq(
                    source.downcast_ref::<io::Error>().unwrap(),
                    cause.as_ref()
                ));
                assert_eq!(store.reads.load(Ordering::Relaxed), 1);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn management_externalizes_raw_fields_and_hydrates_metadata_before_return() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let check = |mut field: Option<String>, expected: &str| -> Result<()> {
        assert_ne!(field.as_deref(), Some(expected));
        codec.hydrate(&mut field)?;
        assert_eq!(field.as_deref(), Some(expected));
        Ok(())
    };
    let create = CreateInstanceRequest {
        instance_id: "instance".into(),
        name: "orchestrator".into(),
        input: Some("create-payload".into()),
        ..Default::default()
    };
    let id = codec
        .send_with(create, async |wire| {
            check(wire.input, "create-payload")?;
            Ok(wire.instance_id)
        })
        .await?;
    assert!(!id.is_empty());
    let event = RaiseEventRequest {
        instance_id: id.clone(),
        name: "event".into(),
        input: Some("event-payload".into()),
    };
    codec
        .send_with(event, async |wire| check(wire.input, "event-payload"))
        .await?;
    let terminate = TerminateRequest {
        instance_id: id.clone(),
        output: Some("terminate-payload".into()),
        recursive: false,
    };
    codec
        .send_with(terminate, async |wire| {
            check(wire.output, "terminate-payload")
        })
        .await?;
    let mut state = OrchestrationState {
        instance_id: id.clone(),
        name: "orchestrator".into(),
        input: Some("metadata-input".into()),
        output: Some("metadata-output".into()),
        custom_status: Some("metadata-status".into()),
        ..Default::default()
    };
    codec.externalize(&mut state, Some(&id))?;
    let hydrated = codec
        .get_with(&id, true, async |body| {
            assert_eq!(body.instance_id, id);
            assert!(body.get_inputs_and_outputs);
            Ok(GetInstanceResponse {
                exists: true,
                orchestration_state: Some(state),
            })
        })
        .await?
        .unwrap();
    assert_eq!(hydrated.input.as_deref(), Some("metadata-input"));
    assert_eq!(hydrated.output.as_deref(), Some("metadata-output"));
    assert_eq!(hydrated.custom_status.as_deref(), Some("metadata-status"));
    Ok(())
}

#[tokio::test]
async fn converted_values_are_externalized_without_a_second_serialization() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let typed = |text: &str| {
        let mut value = None;
        Payload::Typed(text)
            .write_with(&mut value, |s| {
                Ok(format!("text:{}", STANDARD_NO_PAD.encode(s)))
            })
            .unwrap();
        value
    };
    let check = |mut field: Option<String>, expected: &str| -> Result<()> {
        assert_ne!(field.as_deref(), Some(expected));
        codec.hydrate(&mut field)?;
        assert_eq!(field.as_deref(), Some(expected));
        Ok(())
    };
    codec
        .send_with(
            CreateInstanceRequest {
                name: "orchestrator".into(),
                instance_id: "instance".into(),
                input: typed("start"),
                ..Default::default()
            },
            async |wire| check(wire.input, "text:c3RhcnQ"),
        )
        .await?;
    codec
        .send_with(
            RaiseEventRequest {
                name: "event".into(),
                instance_id: "instance".into(),
                input: typed("event"),
            },
            async |wire| check(wire.input, "text:ZXZlbnQ"),
        )
        .await?;
    codec
        .send_with(
            TerminateRequest {
                instance_id: "instance".into(),
                output: typed("output"),
                recursive: false,
            },
            async |wire| check(wire.output, "text:b3V0cHV0"),
        )
        .await?;
    codec
        .send_with(
            SignalEntityRequest {
                name: "add".into(),
                instance_id: "@counter@one".into(),
                input: typed("signal"),
                request_id: "request".into(),
                ..Default::default()
            },
            async |wire| check(wire.input, "text:c2lnbmFs"),
        )
        .await?;
    let mut input = typed("metadata");
    codec.externalize(&mut input, None)?;
    let state = codec
        .get_with("instance", false, async |_| {
            Ok(GetInstanceResponse {
                exists: true,
                orchestration_state: Some(OrchestrationState {
                    instance_id: "instance".into(),
                    input,
                    ..Default::default()
                }),
            })
        })
        .await?
        .unwrap();
    let decoded = read_with(state.input.as_deref(), |text| {
        STANDARD_NO_PAD.decode(text.strip_prefix("text:").unwrap())
    })?;
    assert_eq!(decoded.unwrap(), b"metadata");
    Ok(())
}

#[tokio::test]
async fn invalid_or_failed_mutation_never_reaches_transport() {
    let store = Fake {
        reject_upload: true,
        ..Default::default()
    };
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let event = RaiseEventRequest {
        instance_id: "instance".into(),
        name: "event".into(),
        input: Some("raw".into()),
    };
    let result: Result<()> = codec
        .send_with(event, async |_| panic!("unexpected mutation"))
        .await;
    assert!(matches!(
        result.unwrap_err().downcast_ref::<PayloadError>(),
        Some(PayloadError::Store(_))
    ));
    let disabled = PayloadCodec::disabled();
    let event = RaiseEventRequest {
        instance_id: "instance".into(),
        name: "event".into(),
        input: reference("payload"),
    };
    let result: Result<()> = disabled
        .send_with(event, async |_| panic!("unexpected mutation"))
        .await;
    assert!(matches!(
        result.unwrap_err().downcast_ref::<PayloadError>(),
        Some(PayloadError::Unsupported)
    ));
    let absent = codec
        .get_with("instance", true, async |_| {
            Ok(GetInstanceResponse {
                exists: false,
                orchestration_state: Some(OrchestrationState {
                    input: Some("fake://1".into()),
                    ..Default::default()
                }),
            })
        })
        .await
        .unwrap();
    assert!(absent.is_none());
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
}

fn record(id: i32, kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        event_type: Some(kind),
        ..Default::default()
    }
}

fn finished(id: i32, task: i32, token: String) -> HistoryChunk {
    HistoryChunk {
        events: vec![record(
            id,
            Event::TaskCompleted(TaskCompletedEvent {
                task_scheduled_id: task,
                result: Some(token),
            }),
        )],
    }
}

struct Chunks(std::vec::IntoIter<Result<HistoryChunk, tonic::Status>>);

impl HistoryStream for Chunks {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, tonic::Status> {
        self.0.next().transpose()
    }
}

#[test]
fn client_history_aggregates_and_resolves_the_original_task_payload() -> Result<()> {
    let store = Fake::default();
    let token = store.upload(b"history payload", None)?;
    let codec = PayloadCodec::new(Some(&store), 1, 1024 * 1024)?;
    let history = codec.history_with("abc", &HistoryQuery::new("", 0, 0)?, |body| {
        assert_eq!(body.instance_id, "abc");
        assert!(!body.for_work_item_processing);
        Ok([
            finished(1, 42, token),
            HistoryChunk {
                events: vec![record(
                    2,
                    Event::ExecutionCompleted(ExecutionCompletedEvent::default()),
                )],
            },
        ])
    })?;
    assert_eq!(
        history
            .events
            .iter()
            .map(|e| e.event_id)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let Some(Event::TaskCompleted(task)) = &history.events[0].event_type else {
        panic!()
    };
    assert_eq!(task.result.as_deref(), Some("history payload"));
    assert_eq!(task.task_scheduled_id, 42);
    Ok(())
}

#[tokio::test]
async fn async_client_history_validates_final_status_before_hydration() -> Result<()> {
    let store = Fake::default();
    let token = store.upload(b"async history payload", None)?;
    let codec = PayloadCodec::new(Some(&store), 1, 1024 * 1024)?;
    let query = HistoryQuery::new("", 0, 0)?;
    let chunks = vec![
        Ok(finished(3, 43, token.clone())),
        Err(tonic::Status::unavailable("lost")),
    ];
    let error = codec
        .history_async_with("async-abc", &query, async |_| {
            Ok(Chunks(chunks.into_iter()))
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    let snapshot = codec
        .history_async_with("async-abc", &query, async |body| {
            assert_eq!(body.instance_id, "async-abc");
            Ok(Chunks(vec![Ok(finished(3, 43, token))].into_iter()))
        })
        .await?;
    assert_eq!(snapshot.events.len(), 1);
    assert_eq!(snapshot.events[0].event_id, 3);
    let Some(Event::TaskCompleted(task)) = &snapshot.events[0].event_type else {
        panic!()
    };
    assert_eq!(task.result.as_deref(), Some("async history payload"));
    assert_eq!(task.task_scheduled_id, 43);
    Ok(())
}

#[tokio::test]
async fn history_rejects_wrong_executions_before_reads_and_limits_resolved_bytes() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let start = record(
        -1,
        Event::ExecutionStarted(ExecutionStartedEvent {
            input: reference("other-execution-input"),
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: Some("B".into()),
            }),
            ..Default::default()
        }),
    );
    let generic = record(
        1,
        Event::GenericEvent(GenericEvent {
            data: Some("x".into()),
        }),
    );
    let mismatch = codec
        .history_async_with("instance", &HistoryQuery::new("A", 0, 0)?, async |body| {
            assert_eq!(body.execution_id.as_deref(), Some("A"));
            Ok(Chunks(
                vec![Ok(HistoryChunk {
                    events: vec![generic, start],
                })]
                .into_iter(),
            ))
        })
        .await
        .unwrap_err();
    assert_eq!(
        mismatch.downcast_ref::<HistoryError>(),
        Some(&HistoryError::ExecutionMismatch)
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    let token = store.upload(&[b'x'; 512], None)?;
    let exceeded = codec
        .history_async_with("instance", &HistoryQuery::new("", 1, 128)?, async |_| {
            Ok(Chunks(vec![Ok(finished(1, 1, token))].into_iter()))
        })
        .await
        .unwrap_err();
    assert_eq!(
        exceeded.downcast_ref::<HistoryError>(),
        Some(&HistoryError::LimitExceeded)
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

struct Echo(AtomicUsize);

impl Workflow for Echo {
    const NAME: &'static str = "orchestration";
    const VERSION: &'static str = "1.0";
    const ACTIVITIES: &'static [&'static str] = &["activity"];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        self.0.fetch_add(1, Ordering::Relaxed);
        ctx.set_status(input.clone());
        Ok(input)
    }

    fn activity(&self, instance: &str, task: i32, name: &str, input: Value) -> Result<Value> {
        self.0.fetch_add(1, Ordering::Relaxed);
        assert_eq!((instance, task, name), ("instance", 7, "activity"));
        if input == "large-input" {
            Ok(json!("large-output"))
        } else {
            Ok(json!("x".repeat(64)))
        }
    }
}

fn activity(input: Option<String>) -> ActivityRequest {
    ActivityRequest {
        name: "activity".into(),
        version: Some("1.0".into()),
        task_id: 7,
        input,
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "instance".into(),
            execution_id: None,
        }),
        ..Default::default()
    }
}

fn turn(input: Option<String>) -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        new_events: vec![record(
            -1,
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "orchestration".into(),
                version: Some("1.0".into()),
                input,
                ..Default::default()
            }),
        )],
        ..Default::default()
    }
}

fn permanent(details: &TaskFailureDetails) {
    assert_eq!(details.error_type, "LargePayloadPermanentFailure");
    assert!(details.is_non_retriable);
    assert!(details.inner_failure.is_none());
    assert!(details.error_message.len() <= 1024);
}

#[tokio::test]
async fn activity_and_replay_see_only_resolved_inputs_and_send_only_references() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let workflow = Echo(AtomicUsize::new(0));
    let limits = WorkerLimits::default();
    let mut input = Some(r#""large-input""#.to_owned());
    codec.externalize(&mut input, None)?;
    let mut response = codec
        .activity_response(
            &workflow,
            activity(input.clone()),
            "activity-token".into(),
            limits,
        )
        .await?;
    assert_eq!(response.completion_token, "activity-token");
    assert_ne!(response.result.as_deref(), Some(r#""large-output""#));
    codec.hydrate(&mut response)?;
    assert_eq!(response.result.as_deref(), Some(r#""large-output""#));

    let mut completion = codec
        .orchestration_response(&workflow, turn(input), "token".into(), limits)
        .await?
        .response;
    assert_eq!(completion.completion_token, "token");
    assert!(
        completion
            .custom_status
            .as_deref()
            .unwrap()
            .starts_with("durabletask-payload:v1:")
    );
    let Some(Action::CompleteOrchestration(done)) = &completion.actions[0].orchestrator_action_type
    else {
        panic!()
    };
    assert!(
        done.result
            .as_deref()
            .unwrap()
            .starts_with("durabletask-payload:v1:")
    );
    codec.hydrate(&mut completion)?;
    let Some(Action::CompleteOrchestration(done)) = &completion.actions[0].orchestrator_action_type
    else {
        panic!()
    };
    assert_eq!(done.result.as_deref(), Some(r#""large-input""#));
    assert_eq!(completion.custom_status, done.result);
    assert_eq!(workflow.0.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn registration_and_history_checks_precede_storage_access() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    let workflow = Echo(AtomicUsize::new(0));
    let limits = WorkerLimits::default();
    for mode in ["version", "activity", "missing instance"] {
        let mut req = activity(reference(r#""large input""#));
        match mode {
            "version" => req.version = Some("2.0".into()),
            "activity" => req.name = "other".into(),
            _ => req.orchestration_instance = None,
        }
        assert!(
            codec
                .activity_response(&workflow, req, "token".into(), limits)
                .await
                .is_err()
        );
    }
    for mode in ["version", "unfinished", "reorder", "resumed"] {
        let mut req = turn(reference(r#""large input""#));
        let Some(Event::ExecutionStarted(start)) = &mut req.new_events[0].event_type else {
            panic!()
        };
        match mode {
            "version" => start.version = Some("2.0".into()),
            "unfinished" => req.requires_history_streaming = true,
            "reorder" => {
                req.entity_parameters = Some(OrchestratorEntityParameters {
                    entity_message_reorder_window: Some(prost_types::Duration {
                        seconds: 1,
                        nanos: 0,
                    }),
                })
            }
            _ => {
                start.name = "other".into();
                req.past_events = std::mem::take(&mut req.new_events);
            }
        }
        assert!(
            codec
                .orchestration_response(&workflow, req, "token".into(), limits)
                .await
                .is_err()
        );
    }
    assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    assert_eq!(workflow.0.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn transient_storage_errors_never_become_permanent_workflow_failures() -> Result<()> {
    let limits = WorkerLimits::default();
    for mode in ["read", "cancel", "upload"] {
        let store = Fake {
            failure: Some(Arc::new(io::Error::other("unavailable"))),
            cancel: mode == "cancel",
            reject_upload: mode == "upload",
            ..Default::default()
        };
        let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
        let worker = Echo(AtomicUsize::new(0));
        let input = if mode == "upload" {
            Some(json!("x".repeat(64)).to_string())
        } else {
            reference(r#""large input""#)
        };
        let first = codec
            .activity_response(&worker, activity(input.clone()), "token".into(), limits)
            .await
            .unwrap_err();
        let second = codec
            .orchestration_response(&worker, turn(input), "token".into(), limits)
            .await
            .unwrap_err();
        for err in [first, second] {
            let cause = err.downcast_ref::<PayloadError>().unwrap();
            assert!(!cause.is_permanent());
            assert_eq!(
                matches!(cause, PayloadError::Cancelled(_)),
                mode == "cancel"
            );
        }
        assert_eq!(
            worker.0.load(Ordering::Relaxed),
            if mode == "upload" { 2 } else { 0 }
        );
    }
    Ok(())
}

#[tokio::test]
async fn permanent_activity_errors_clear_the_result_and_keep_the_delivery_token() -> Result<()> {
    let store = Fake::default();
    store.upload(br#""large inpuX""#, None)?;
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    let workflow = Echo(AtomicUsize::new(0));
    for (input, reason) in [
        (reference(r#""large input""#), "SHA-256 mismatch"),
        (Some(r#""input""#.into()), "exceeds 32"),
    ] {
        let reply = codec
            .activity_response(
                &workflow,
                activity(input),
                "token".into(),
                WorkerLimits::default(),
            )
            .await?;
        assert_eq!(reply.completion_token, "token");
        assert_eq!(reply.task_id, 7);
        assert!(reply.result.is_none());
        let details = reply.failure_details.unwrap();
        permanent(&details);
        assert!(details.error_message.contains(reason));
    }
    assert_eq!(workflow.0.load(Ordering::Relaxed), 1);
    Ok(())
}

struct Transfer;

impl Workflow for Transfer {
    const NAME: &'static str = "orchestration";
    const VERSION: &'static str = "1.0";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let members = [EntityId::new("stock", "a")?, EntityId::new("stock", "b")?];
        let mut scopes = Scopes::new(ctx)?;
        scopes.lock_entities(&scopes.root(), &members, None)?;
        drop(scopes);
        ctx.set_status(json!("x".repeat(4096)));
        ctx.wait_any_event(&["Continue"], Duration::from_secs(60))?;
        Ok(Value::Null)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

#[tokio::test]
async fn a_lock_request_loaded_from_storage_is_released_by_a_failed_turn() -> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
    let started = || {
        let mut req = turn(None);
        req.entity_parameters = Some(OrchestratorEntityParameters {
            entity_message_reorder_window: Some(prost_types::Duration::default()),
        });
        let mut clock = record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {}));
        clock.timestamp = Some(prost_types::Timestamp::default());
        req.new_events.insert(0, clock);
        req
    };
    let run = async |req| {
        codec
            .orchestration_response(&Transfer, req, "token".into(), WorkerLimits::default())
            .await
    };
    let first = run(started()).await?.response;
    let Some(Action::SendEntityMessage(send)) = &first.actions[0].orchestrator_action_type else {
        panic!("{first:?}")
    };
    let Some(Entity::EntityLockRequested(lock)) = &send.entity_message_type else {
        panic!("{first:?}")
    };
    let section = lock.critical_section_id.clone();

    // The history of the legacy protocol keeps the request as an ordinary event.
    let body = json!({"id":section,"lockset":lock.lock_set}).to_string();
    let mut input = Some(body.clone());
    codec.externalize(&mut input, None)?;
    assert_ne!(input, Some(body));
    // The turn cannot send its status. Then a turn cannot load its workflow input.
    for damaged in [false, true] {
        let mut req = started();
        req.past_events = std::mem::take(&mut req.new_events);
        if damaged && let Some(Event::ExecutionStarted(start)) = &mut req.past_events[1].event_type
        {
            start.input = Some("durabletask-payload:v1:lost".into());
        }
        req.past_events.push(record(
            first.actions[0].id,
            Event::EventSent(EventSentEvent {
                instance_id: lock.lock_set[0].clone(),
                name: "op".into(),
                input: input.clone(),
            }),
        ));
        req.new_events = vec![record(
            -1,
            Event::EventRaised(EventRaisedEvent {
                name: section.clone(),
                input: None,
            }),
        )];
        let output = run(req).await?;
        assert_eq!(output.dropped_unlocks, 0);
        let (end, unlocks) = output.response.actions.split_last().unwrap();
        let Some(Action::CompleteOrchestration(done)) = &end.orchestrator_action_type else {
            panic!("missing failure")
        };
        permanent(done.failure_details.as_ref().unwrap());
        let released: Vec<_> = unlocks
            .iter()
            .map(|action| {
                let Some(Action::SendEntityMessage(send)) = &action.orchestrator_action_type else {
                    panic!("unexpected action")
                };
                let Some(Entity::EntityUnlockSent(unlock)) = &send.entity_message_type else {
                    panic!("unexpected message")
                };
                assert_eq!(unlock.critical_section_id, section);
                unlock.target_instance_id.as_deref().unwrap()
            })
            .collect();
        assert_eq!(released, ["@stock@a", "@stock@b"]);
    }
    Ok(())
}

#[tokio::test]
async fn a_lost_lock_request_is_read_once_and_reported_once() -> Result<()> {
    let store = Fake::default();
    let body = r#"{"id":"6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b031"}"#;
    store.upload(body.replace('1', "2").as_bytes(), None)?;
    let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
    let mut req = turn(None);
    req.new_events.push(record(
        0,
        Event::EventSent(EventSentEvent {
            instance_id: "@stock@a".into(),
            name: "op".into(),
            input: reference(body),
        }),
    ));
    let workflow = Echo(AtomicUsize::new(0));
    let output = codec
        .orchestration_response(&workflow, req, "token".into(), WorkerLimits::default())
        .await?;
    assert_eq!(output.dropped_unlocks, 1);
    // A second download could fail for another reason and undo the decision.
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    let [end] = output.response.actions.as_slice() else {
        panic!("unexpected actions")
    };
    let Some(Action::CompleteOrchestration(done)) = &end.orchestrator_action_type else {
        panic!("missing failure")
    };
    permanent(done.failure_details.as_ref().unwrap());
    Ok(())
}

#[tokio::test]
async fn permanent_failure_releases_held_locks_except_on_a_rejected_rewind() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    let workflow = Echo(AtomicUsize::new(0));
    for rewind in [false, true] {
        let mut req = turn(reference(r#""large input""#));
        req.past_events = std::mem::take(&mut req.new_events);
        req.past_events.push(record(
            0,
            Event::EntityLockRequested(EntityLockRequestedEvent {
                critical_section_id: "section".into(),
                lock_set: vec!["@counter@key".into()],
                ..Default::default()
            }),
        ));
        if rewind {
            req.past_events.push(record(
                -1,
                Event::ExecutionCompleted(ExecutionCompletedEvent {
                    orchestration_status: OrchestrationStatus::Failed.into(),
                    ..Default::default()
                }),
            ));
            req.new_events = vec![
                record(-1, Event::OrchestratorStarted(OrchestratorStartedEvent {})),
                record(
                    -1,
                    Event::ExecutionRewound(ExecutionRewoundEvent::default()),
                ),
            ];
        }
        let output = codec
            .orchestration_response(&workflow, req, "token".into(), WorkerLimits::default())
            .await?;
        assert_eq!(output.response.completion_token, "token");
        let actions = output.response.actions;
        assert_eq!(actions.len(), if rewind { 1 } else { 2 });
        if !rewind {
            assert_eq!(actions[0].id, -1);
            let Some(Action::SendEntityMessage(msg)) = &actions[0].orchestrator_action_type else {
                panic!()
            };
            let Some(Entity::EntityUnlockSent(unlock)) = &msg.entity_message_type else {
                panic!()
            };
            assert_eq!(unlock.target_instance_id.as_deref(), Some("@counter@key"));
            assert_eq!(unlock.critical_section_id, "section");
        }
        let Some(Action::CompleteOrchestration(done)) =
            &actions.last().unwrap().orchestrator_action_type
        else {
            panic!()
        };
        permanent(done.failure_details.as_ref().unwrap());
    }
    assert_eq!(workflow.0.load(Ordering::Relaxed), 0);
    Ok(())
}

fn entity_batch(input: Option<String>) -> (EntityBatchRequest, Vec<OperationInfo>) {
    let mut batch = EntityBatchRequest {
        instance_id: "@counter@key".into(),
        entity_state: Some(r#""state""#.into()),
        ..Default::default()
    };
    let mut routes = Vec::new();
    for name in ["first", "second", "third"] {
        batch.operations.push(OperationRequest {
            operation: name.into(),
            request_id: name.into(),
            ..Default::default()
        });
        routes.push(OperationInfo {
            request_id: name.into(),
            response_destination: None,
        });
    }
    batch.operations[0].input = input;
    (batch, routes)
}

#[tokio::test]
async fn permanent_entity_failure_keeps_the_checkpoint_routes_and_prior_operation_errors()
-> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 16, 32)?;
    for missing in [false, true] {
        let (batch, routes) = entity_batch(if missing {
            reference(r#""large input""#)
        } else {
            None
        });
        let original = batch.entity_state.clone();
        let expected_routes = routes.clone();
        let reply = codec
            .entity_response(batch, routes, "token".into(), 65536, async |_, _| {
                assert!(!missing);
                let success = OperationResult {
                    result_type: Some(Outcome::Success(OperationResultSuccess::default())),
                };
                let failure = OperationResult {
                    result_type: Some(Outcome::Failure(OperationResultFailure {
                        failure_details: Some(TaskFailureDetails {
                            error_message: "operation failed".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                };
                Ok(EntityBatchResult {
                    entity_state: Some(json!("x".repeat(64)).to_string()),
                    actions: vec![OperationAction::default()],
                    results: vec![success.clone(), failure, success],
                    ..Default::default()
                })
            })
            .await?;
        assert!(reply.failure_details.is_none());
        assert_eq!(reply.completion_token, "token");
        assert_eq!(reply.entity_state, original);
        assert_eq!(reply.operation_infos, expected_routes);
        assert_eq!(reply.results.len(), 3);
        assert!(reply.actions.is_empty());
        for (index, result) in reply.results.iter().enumerate() {
            let Some(Outcome::Failure(fail)) = &result.result_type else {
                panic!()
            };
            let details = fail.failure_details.as_ref().unwrap();
            if !missing && index == 1 {
                assert_eq!(details.error_message, "operation failed");
                assert!(!details.is_non_retriable);
            } else {
                permanent(details);
                if missing {
                    assert!(fail.start_time_utc.is_some());
                } else {
                    assert!(details.error_message.contains("exceeds 32"));
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn entity_cancel_abandons_and_transient_failure_returns_a_retryable_batch_error() -> Result<()>
{
    for cancel in [false, true] {
        let store = Fake {
            cancel,
            failure: Some(Arc::new(io::Error::other("private location"))),
            ..Default::default()
        };
        let codec = PayloadCodec::new(Some(&store), 16, 1024)?;
        let (batch, routes) = entity_batch(reference(r#""large input""#));
        let result = codec
            .entity_response(batch, routes, "token".into(), 65536, async |_, _| {
                panic!("entity must not execute before hydration")
            })
            .await;
        if cancel {
            assert!(matches!(
                result.unwrap_err().downcast_ref::<PayloadError>(),
                Some(PayloadError::Cancelled(_))
            ));
        } else {
            let reply = result?;
            let failure = reply.failure_details.unwrap();
            assert!(!failure.is_non_retriable);
            assert!(!failure.error_message.contains("private location"));
            assert!(reply.actions.is_empty());
            assert!(reply.results.is_empty());
            assert!(reply.entity_state.is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn entity_result_size_is_measured_after_offload_and_preserves_old_state_on_rollback()
-> Result<()> {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 8192, 16384)?;
    let (mut batch, routes) = entity_batch(None);
    let original = "s".repeat(4096);
    batch.entity_state = Some(original.clone());
    let reply = codec
        .entity_response(batch, routes, "token".into(), 2048, async |batch, _| {
            assert_eq!(batch.entity_state.as_deref(), Some(original.as_str()));
            Ok(EntityBatchResult {
                entity_state: Some("new".into()),
                results: vec![
                    OperationResult {
                        result_type: Some(Outcome::Success(OperationResultSuccess {
                            result: Some("x".repeat(5000)),
                            ..Default::default()
                        })),
                    };
                    3
                ],
                ..Default::default()
            })
        })
        .await?;
    assert!(reply.encoded_len() <= 2048);
    assert_eq!(reply.results.len(), 3);
    for op in &reply.results {
        let Some(Outcome::Failure(f)) = &op.result_type else {
            panic!()
        };
        assert_eq!(
            f.failure_details.as_ref().unwrap().error_type,
            "EntityResultTooLarge"
        );
    }
    let mut state = reply.entity_state;
    assert_ne!(state.as_deref(), Some(original.as_str()));
    codec.hydrate(&mut state)?;
    assert_eq!(state, Some(original));
    Ok(())
}

#[tokio::test]
async fn fetched_payload_replaces_its_token_before_a_commit_and_externalizes_new_state()
-> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let (mut batch, routes) = entity_batch(Some(store.upload(b"add", None)?));
    batch.entity_state = Some(store.upload(b"state", None)?);
    let reply = codec
        .entity_response(
            batch,
            routes,
            "token".into(),
            4096,
            async |batch, routes| {
                assert_eq!(batch.operations[0].input.as_deref(), Some("add"));
                assert_eq!(batch.entity_state.as_deref(), Some("state"));
                assert_eq!(routes.len(), 3);
                Ok(EntityBatchResult {
                    entity_state: Some("new-state".into()),
                    results: vec![
                        OperationResult {
                            result_type: Some(Outcome::Success(OperationResultSuccess {
                                result: Some("applied".into()),
                                ..Default::default()
                            })),
                        };
                        3
                    ],
                    ..Default::default()
                })
            },
        )
        .await?;
    let token = reply.entity_state.unwrap();
    assert_eq!(store.download(&token, 1024)?, b"new-state");
    for result in reply.results {
        let Some(Outcome::Success(out)) = result.result_type else {
            panic!()
        };
        assert_eq!(store.download(&out.result.unwrap(), 1024)?, b"applied");
    }
    Ok(())
}

fn execution(id: Option<&str>, input: Option<String>) -> HistoryEvent {
    record(
        0,
        Event::ExecutionStarted(ExecutionStartedEvent {
            input,
            orchestration_instance: Some(OrchestrationInstance {
                instance_id: "instance".into(),
                execution_id: id.map(str::to_owned),
            }),
            ..Default::default()
        }),
    )
}

fn history_chunks(groups: Vec<Vec<HistoryEvent>>) -> Chunks {
    Chunks(
        groups
            .into_iter()
            .map(|events| Ok(HistoryChunk { events }))
            .collect::<Vec<_>>()
            .into_iter(),
    )
}

#[tokio::test]
async fn stream_pins_before_hydration_and_rechecks_each_start() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let token = store.upload(b"other execution", None)?;
    let held = record(1, Event::OrchestratorStarted(Default::default()));
    let correct = execution(Some("A"), None);
    let wrong = execution(Some("B"), Some(token.clone()));
    let query = HistoryQuery::new("A", 1, 1024)?;
    for (groups, expected, error) in [
        (vec![], vec![], HistoryError::ExecutionMismatch),
        (
            vec![vec![held.clone()]],
            vec![],
            HistoryError::ExecutionMismatch,
        ),
        (
            vec![vec![held.clone(), execution(None, None)]],
            vec![],
            HistoryError::ExecutionMismatch,
        ),
        (
            vec![vec![held.clone()], vec![wrong.clone()]],
            vec![],
            HistoryError::ExecutionMismatch,
        ),
        (
            vec![vec![held.clone(), correct], vec![wrong]],
            vec![1, 0],
            HistoryError::ExecutionMismatch,
        ),
        (
            vec![vec![held.clone()], vec![held, execution(Some("A"), None)]],
            vec![],
            HistoryError::LimitExceeded,
        ),
        (
            vec![
                finished(2, 1, token.clone()).events,
                vec![execution(Some("B"), None)],
            ],
            vec![],
            HistoryError::ExecutionMismatch,
        ),
    ] {
        let mut ids = Vec::new();
        let failure = codec
            .stream_history_with(
                "instance",
                &query,
                async |_| Ok(history_chunks(groups)),
                |event| {
                    ids.push(event.event_id);
                    Ok(())
                },
            )
            .await
            .unwrap_err();
        assert_eq!(failure.downcast_ref(), Some(&error));
        assert_eq!(ids, expected);
        assert_eq!(store.reads.load(Ordering::Relaxed), 0);
    }
    let mut executions = vec![];
    codec
        .stream_history_with(
            "instance",
            &HistoryQuery::new("", 1, 1)?,
            async |_| {
                Ok(history_chunks(vec![vec![
                    execution(Some("A"), None),
                    execution(Some("B"), None),
                ]]))
            },
            |event| {
                let Some(Event::ExecutionStarted(start)) = event.event_type else {
                    panic!()
                };
                executions.push(start.orchestration_instance.unwrap().execution_id.unwrap());
                Ok(())
            },
        )
        .await?;
    assert_eq!(executions, ["A", "B"]);
    Ok(())
}

#[tokio::test]
async fn stream_limits_only_the_held_prefix_and_flushes_in_order() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 8192)?;
    let query = HistoryQuery::new("A", 1, 1024)?;
    let item = |id, data: &str| {
        record(
            id,
            Event::GenericEvent(GenericEvent {
                data: Some(data.into()),
            }),
        )
    };
    let large = "x".repeat(4096);
    let failure = codec
        .stream_history_with(
            "instance",
            &query,
            async |_| {
                Ok(history_chunks(vec![vec![
                    item(1, &large),
                    execution(Some("A"), None),
                ]]))
            },
            |_| panic!("unconfirmed history"),
        )
        .await
        .unwrap_err();
    assert_eq!(failure.downcast_ref(), Some(&HistoryError::LimitExceeded));
    let token = store.upload(b"resolved", None)?;
    let mut seen = vec![];
    codec
        .stream_history_with(
            "instance",
            &query,
            async |request| {
                assert_eq!(request.instance_id, "instance");
                assert_eq!(request.execution_id.as_deref(), Some("A"));
                assert!(!request.for_work_item_processing);
                Ok(history_chunks(vec![
                    vec![item(1, "one")],
                    vec![],
                    vec![execution(Some("A"), Some(token))],
                    vec![item(2, "two"), item(3, &large)],
                ]))
            },
            |event| {
                let data = match event.event_type.unwrap() {
                    Event::GenericEvent(item) => item.data.unwrap(),
                    Event::ExecutionStarted(start) => start.input.unwrap(),
                    _ => panic!(),
                };
                seen.push(data);
                Ok(())
            },
        )
        .await?;
    assert_eq!(seen, ["one", "resolved", "two", large.as_str()]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn stream_stops_on_a_handler_error_and_preserves_receive_status() -> Result<()> {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024)?;
    let query = HistoryQuery::new("", 0, 0)?;
    let source = || {
        Chunks(
            vec![
                Ok(HistoryChunk {
                    events: vec![execution(Some("A"), None)],
                }),
                Err(tonic::Status::cancelled("interrupted")),
            ]
            .into_iter(),
        )
    };
    let error = codec
        .stream_history_with(
            "instance",
            &query,
            async |_| Ok(source()),
            |_| Err(io::Error::other("stop").into()),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().to_string(),
        "stop"
    );
    let error = codec
        .stream_history_with("instance", &query, async |_| Ok(source()), |_| Ok(()))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::Cancelled
    );
    let error = codec
        .stream_history_with(
            "",
            &query,
            async |_| -> Result<Chunks> { panic!() },
            |_| Ok(()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&HistoryError::InvalidArgument));
    Ok(())
}
