//! Microsoft durabletask-go/api, internal/largepayload, payload and Python test_large_payload.py.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use durabletask::{
    payload::{
        AsyncPayloadStore, MemoryStore, Payload, PayloadCodec, PayloadError, PayloadFields,
        PayloadPolicy, PayloadStore, StorageFormat, decode_json, encode_json, read_with,
    },
    wire::{
        history_event::EventType as Event, operation_action::OperationActionType as Op,
        operation_result::ResultType, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType, *,
    },
};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    io,
    sync::{Arc, Mutex},
};

#[test]
fn json_preserves_presence_and_rejects_invalid_input() {
    #[derive(Serialize, Deserialize)]
    struct Record {
        value: String,
    }
    let text = encode_json(&Record {
        value: "test".into(),
    })
    .unwrap();
    assert_eq!(text, r#"{"value":"test"}"#);
    assert_eq!(
        decode_json::<Record>(Some(&text)).unwrap().unwrap().value,
        "test"
    );
    assert_eq!(decode_json::<u32>(None).unwrap(), None);
    assert_eq!(
        decode_json::<Option<u32>>(Some("null")).unwrap(),
        Some(None)
    );
    for malformed in ["", "{", "false"] {
        assert!(decode_json::<u32>(Some(malformed)).is_err());
    }
}

#[test]
fn typed_requests_use_converter_and_raw_requests_bypass_it() {
    let mut create = CreateInstanceRequest::default();
    let mut event = RaiseEventRequest::default();
    let mut terminate = TerminateRequest::default();
    let mut signal = SignalEntityRequest::default();
    let mut converted = Vec::new();
    let mut rejected = Vec::new();
    for field in [
        &mut create.input,
        &mut event.input,
        &mut terminate.output,
        &mut signal.input,
    ] {
        Payload::Typed("value")
            .write_with(field, |v| {
                converted.push(v);
                Ok("converted".into())
            })
            .unwrap();
        assert_eq!(field.as_deref(), Some("converted"));
        Payload::<&str>::Raw("raw".into())
            .write_with(field, |v| {
                rejected.push(v);
                Err(PayloadError::EmptyEncoding)
            })
            .unwrap();
        assert_eq!(field.as_deref(), Some("raw"));
    }
    assert_eq!(converted, ["value"; 4]);
    assert!(rejected.is_empty());
    let nil: Option<&i32> = None;
    Payload::from(nil).write_json(&mut signal.input).unwrap();
    assert!(signal.input.is_none());
}

#[test]
fn failed_conversion_never_falls_back_or_mutates_a_request() {
    let mut req = CreateInstanceRequest::default();
    let cause = Arc::new(io::Error::other("converter failed"));
    let (sender, _receiver) = std::sync::mpsc::channel::<i32>();
    let error = Payload::Typed(sender)
        .write_with(&mut req.input, |_| {
            Err(PayloadError::Converter(cause.clone()))
        })
        .unwrap_err();
    let PayloadError::Converter(actual) = error else {
        panic!("unexpected error")
    };
    assert!(std::ptr::eq(
        actual.downcast_ref::<io::Error>().unwrap(),
        cause.as_ref()
    ));
    assert!(req.input.is_none());

    let err = Payload::Typed("value")
        .write_with(&mut req.input, |_| Ok(String::new()))
        .unwrap_err();
    assert!(err.to_string().contains("empty payload"));
    assert!(req.input.is_none());
}

#[test]
fn metadata_uses_the_selected_converter_in_field_order() {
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
    let mut seen = Vec::new();
    for (field, expected) in [
        (state.input.as_deref(), "input"),
        (state.output.as_deref(), "output"),
        (state.custom_status.as_deref(), "status"),
        (entity.serialized_state.as_deref(), "state"),
    ] {
        let value = read_with(field, |text| {
            seen.push(text.to_owned());
            Ok::<_, io::Error>(text.to_owned())
        })
        .unwrap();
        assert_eq!(value.as_deref(), Some(expected));
    }
    assert_eq!(seen, ["input", "output", "status", "state"]);
}

#[test]
fn generic_options_and_memory_storage_are_bounded_and_isolated() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 0, 0).unwrap();
    assert_eq!(codec.limits(), (64 * 1024, 64 * 1024 * 1024));
    assert!(matches!(
        PayloadCodec::<MemoryStore>::new(None, 0, 0),
        Err(PayloadError::InvalidOptions)
    ));
    assert!(PayloadCodec::new(Some(&store), 10, 9).is_err());

    let mut original = b"payload".to_vec();
    let location = store.upload(&original, None).unwrap();
    original[0] = b'X';
    let mut first = store.download(&location, 1024).unwrap();
    assert_eq!(first, b"payload");
    first[0] = b'Y';
    assert_eq!(store.download(&location, 1024).unwrap(), b"payload");
    assert!(matches!(
        store.download(&location, 6),
        Err(PayloadError::TooLarge { .. })
    ));
    for unknown in [location.as_str(), "file://sha256/abc"] {
        let error = MemoryStore::default().download(unknown, 1024).unwrap_err();
        assert!(matches!(error, PayloadError::InvalidReference));
        assert!(error.is_permanent());
    }
}

#[test]
fn generic_descriptor_matches_go_and_verifies_downloads() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 4, 1024).unwrap();
    let mut field = Some("large payload".to_owned());
    codec.externalize(&mut field, None).unwrap();
    assert_ne!(field.as_deref(), Some("large payload"));
    codec.hydrate(&mut field).unwrap();
    assert_eq!(field.as_deref(), Some("large payload"));

    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let mut field = Some("payload".to_owned());
    codec.externalize(&mut field, None).unwrap();
    let token = field.clone();
    let encoded = field
        .as_deref()
        .unwrap()
        .strip_prefix("durabletask-payload:v1:")
        .unwrap();
    let descriptor = URL_SAFE_NO_PAD.decode(encoded).unwrap();
    let digest = "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5";
    assert_eq!(
        String::from_utf8(descriptor).unwrap(),
        format!(r#"{{"location":"memory://sha256/{digest}","size":7,"sha256":"{digest}"}}"#)
    );
    codec.externalize(&mut field, None).unwrap();
    assert_eq!(field, token);
    for changed in ["tampered", "payloae"] {
        let error = codec
            .hydrate_with(&mut field, |_, _| Ok(changed.as_bytes().to_vec()))
            .unwrap_err();
        assert!(matches!(error, PayloadError::Integrity));
        assert_eq!(field, token);
    }

    let disabled = PayloadCodec::disabled();
    let mut activity = ActivityRequest {
        input: token.clone(),
        ..Default::default()
    };
    let mut state = OrchestrationState {
        output: token,
        ..Default::default()
    };
    for result in [
        disabled.hydrate(&mut field),
        disabled.externalize(&mut field, None),
        disabled.hydrate(&mut activity),
        disabled.hydrate(&mut state),
    ] {
        assert!(matches!(result, Err(PayloadError::Unsupported)));
    }
}

#[test]
fn bad_descriptors_and_size_violations_precede_storage_access() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 4).unwrap();
    let mut oversized = Some("oversized".to_owned());
    assert!(matches!(
        codec.externalize(&mut oversized, None),
        Err(PayloadError::TooLarge { .. })
    ));
    for encoded in [
        "not-base64".to_owned(),
        URL_SAFE_NO_PAD.encode(b"{"),
        URL_SAFE_NO_PAD.encode(r#"{"location":"x","size":-1,"sha256":"x"}"#),
        URL_SAFE_NO_PAD.encode(format!(
            r#"{{"location":"x","size":5,"sha256":"{}"}}"#,
            "a".repeat(64)
        )),
        URL_SAFE_NO_PAD.encode(format!(
            r#"{{"location":"x","size":1,"sha256":"{}"}}"#,
            "g".repeat(64)
        )),
    ] {
        let mut field = Some(format!("durabletask-payload:v1:{encoded}"));
        let error = codec
            .hydrate_with(&mut field, |_, _| panic!("unvalidated read"))
            .unwrap_err();
        assert!(matches!(error, PayloadError::InvalidReference));
        assert!(matches!(
            codec.externalize(&mut field, None),
            Err(PayloadError::InvalidReference)
        ));
    }
    let mut inline = Some("x".to_owned());
    codec.externalize(&mut inline, None).unwrap();
    assert_eq!(inline.as_deref(), Some("x"));
    codec.externalize_any_size(&mut inline, None).unwrap();
    assert!(inline.unwrap().starts_with("durabletask-payload:v1:"));
    for token in ["blob:v1:untrusted", "blob:v2:untrusted"] {
        let mut value = Some(token.to_owned());
        assert!(matches!(
            codec.hydrate(&mut value),
            Err(PayloadError::Unsupported)
        ));
    }
}

const NATIVE: &str = "blob:v2:https://account.example/payload";
const PREFIX: &str = "blob:v1:test-container:";

struct Native(StorageFormat);
impl PayloadPolicy for Native {
    fn format(&self) -> StorageFormat {
        self.0
    }
    fn recognizes(&self, value: &str) -> bool {
        value.starts_with("blob:v2:")
    }
    fn validate_token(&self, value: &str) -> Result<(), PayloadError> {
        if value == NATIVE {
            Ok(())
        } else {
            Err(PayloadError::InvalidReference)
        }
    }
}
impl PayloadStore for Native {
    fn upload(&self, data: &[u8], _: Option<&str>) -> Result<String, PayloadError> {
        assert_eq!(data, b"payload");
        Ok(NATIVE.into())
    }
    fn download(&self, token: &str, _: usize) -> Result<Vec<u8>, PayloadError> {
        assert_eq!(token, NATIVE);
        Ok(b"payload".to_vec())
    }
}

#[test]
fn native_tokens_are_validated_and_respect_inclusive_thresholds() {
    for (format, threshold) in [
        (StorageFormat::Native, 4),
        (StorageFormat::InclusiveNative, 7),
    ] {
        let store = Native(format);
        let codec = PayloadCodec::new(Some(&store), threshold, 1024).unwrap();
        let mut field = Some("payload".to_owned());
        codec.externalize(&mut field, None).unwrap();
        assert_eq!(field.as_deref(), Some(NATIVE));
        codec.hydrate(&mut field).unwrap();
        assert_eq!(field.as_deref(), Some("payload"));
        let mut malformed = Some("blob:v2:malformed".to_owned());
        assert!(matches!(
            codec.hydrate(&mut malformed),
            Err(PayloadError::InvalidReference)
        ));
        assert!(matches!(
            codec.externalize(&mut malformed, None),
            Err(PayloadError::InvalidReference)
        ));
        let mut token = Some(NATIVE.to_owned());
        assert!(matches!(
            codec.hydrate_with(&mut token, |_, _| Ok(vec![0; 1025])),
            Err(PayloadError::TooLarge { .. })
        ));
        assert!(matches!(
            codec.hydrate_with(&mut token, |_, _| Ok(vec![255])),
            Err(PayloadError::InvalidUtf8)
        ));
        assert_eq!(token.as_deref(), Some(NATIVE));
    }
}

fn action(id: i32, kind: Action) -> OrchestratorAction {
    OrchestratorAction {
        id,
        orchestrator_action_type: Some(kind),
    }
}

fn schedule(id: i32, input: Option<String>) -> OrchestratorAction {
    action(
        id,
        Action::ScheduleTask(ScheduleTaskAction {
            input,
            ..Default::default()
        }),
    )
}

fn history(kind: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: 1,
        event_type: Some(kind),
        ..Default::default()
    }
}

fn success(value: String) -> OperationResult {
    OperationResult {
        result_type: Some(ResultType::Success(OperationResultSuccess {
            result: Some(value),
            ..Default::default()
        })),
    }
}

fn signal(value: &str) -> OperationAction {
    OperationAction {
        id: 1,
        operation_action_type: Some(Op::SendSignal(SendSignalAction {
            input: Some(value.into()),
            ..Default::default()
        })),
    }
}

#[test]
fn history_payload_kinds_round_trip_without_changing_other_fields() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    for kind in [
        Event::EventRaised(EventRaisedEvent {
            input: Some("raised".into()),
            ..Default::default()
        }),
        Event::GenericEvent(GenericEvent {
            data: Some("generic".into()),
        }),
        Event::ExecutionSuspended(ExecutionSuspendedEvent {
            input: Some("suspended".into()),
        }),
        Event::ExecutionResumed(ExecutionResumedEvent {
            input: Some("resumed".into()),
        }),
        Event::EventSent(EventSentEvent {
            input: Some("sent".into()),
            ..Default::default()
        }),
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some("terminated".into()),
            ..Default::default()
        }),
        Event::ContinueAsNew(ContinueAsNewEvent {
            input: Some("continued".into()),
        }),
        Event::ExecutionRewound(ExecutionRewoundEvent {
            input: Some("rewound".into()),
            ..Default::default()
        }),
        Event::EntityOperationSignaled(EntityOperationSignaledEvent {
            input: Some("signal".into()),
            ..Default::default()
        }),
        Event::EntityOperationCalled(EntityOperationCalledEvent {
            input: Some("call".into()),
            ..Default::default()
        }),
        Event::EntityOperationCompleted(EntityOperationCompletedEvent {
            output: Some("result".into()),
            ..Default::default()
        }),
        Event::HistoryState(HistoryStateEvent {
            orchestration_state: Some(OrchestrationState {
                input: Some("input".into()),
                output: Some("output".into()),
                custom_status: Some("status".into()),
                ..Default::default()
            }),
        }),
    ] {
        let original = history(kind);
        let mut event = original.clone();
        codec.externalize(&mut event, None).unwrap();
        assert_ne!(event, original);
        if let Some(Event::HistoryState(snapshot)) = &event.event_type {
            let s = snapshot.orchestration_state.as_ref().unwrap();
            for field in [&s.input, &s.output, &s.custom_status] {
                assert!(
                    field
                        .as_deref()
                        .unwrap()
                        .starts_with("durabletask-payload:v1:")
                );
            }
        }
        codec.hydrate(&mut event).unwrap();
        assert_eq!(event, original);
    }
}

#[test]
fn entity_batches_and_orchestration_actions_transform_only_payloads() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let disabled = PayloadCodec::disabled();
    let mut request = EntityBatchRequest {
        entity_state: Some("state".into()),
        operations: vec![OperationRequest {
            input: Some("input".into()),
            ..Default::default()
        }],
        ..Default::default()
    };
    codec.externalize(&mut request.entity_state, None).unwrap();
    codec
        .externalize(&mut request.operations[0].input, None)
        .unwrap();
    assert!(matches!(
        disabled.hydrate(&mut request),
        Err(PayloadError::Unsupported)
    ));
    let mut disabled_result = EntityBatchResult {
        entity_state: request.entity_state.clone(),
        ..Default::default()
    };
    assert!(matches!(
        disabled.externalize(&mut disabled_result, None),
        Err(PayloadError::Unsupported)
    ));
    codec.hydrate(&mut request).unwrap();
    assert_eq!(request.entity_state.as_deref(), Some("state"));
    assert_eq!(request.operations[0].input.as_deref(), Some("input"));

    let mut result = EntityBatchResult {
        entity_state: Some("next-state".into()),
        results: vec![success("output".into())],
        actions: vec![
            signal("signal"),
            OperationAction {
                id: 2,
                operation_action_type: Some(Op::StartNewOrchestration(
                    StartNewOrchestrationAction {
                        input: Some("start".into()),
                        ..Default::default()
                    },
                )),
            },
        ],
        ..Default::default()
    };
    let mut response = OrchestratorResponse {
        custom_status: Some("status".into()),
        actions: vec![
            schedule(1, Some("activity".into())),
            action(
                2,
                Action::CreateSubOrchestration(CreateSubOrchestrationAction {
                    input: Some("child".into()),
                    ..Default::default()
                }),
            ),
            action(
                3,
                Action::CompleteOrchestration(CompleteOrchestrationAction {
                    result: Some("result".into()),
                    ..Default::default()
                }),
            ),
            action(
                4,
                Action::SendEntityMessage(SendEntityMessageAction {
                    entity_message_type: Some(EntityMessageType::EntityOperationCalled(
                        EntityOperationCalledEvent {
                            input: Some("entity".into()),
                            ..Default::default()
                        },
                    )),
                }),
            ),
        ],
        ..Default::default()
    };
    fn check<T: PayloadFields + Clone + PartialEq + std::fmt::Debug>(
        codec: &PayloadCodec<'_, MemoryStore>,
        msg: &mut T,
        count: usize,
    ) {
        let original = msg.clone();
        codec.externalize(msg, None).unwrap();
        let mut fields = vec![];
        msg.payload_fields(&mut fields);
        assert_eq!(fields.len(), count);
        for field in fields {
            assert!(field.starts_with("durabletask-payload:v1:"));
            let mut one = Some(field.clone());
            codec.hydrate(&mut one).unwrap();
            assert_ne!(one.as_deref(), Some(field.as_str()));
        }
        codec.hydrate(msg).unwrap();
        assert_eq!(*msg, original);
    }
    check(&codec, &mut result, 4);
    check(&codec, &mut response, 5);
}

#[test]
fn resolving_multi_field_messages_preserves_each_position() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let external = |s: &str| {
        let mut field = Some(s.to_owned());
        codec.externalize(&mut field, None).unwrap();
        assert_ne!(field.as_deref(), Some(s));
        field
    };
    let started = |s: &str| {
        history(Event::ExecutionStarted(ExecutionStartedEvent {
            input: external(s),
            ..Default::default()
        }))
    };
    let mut request = OrchestratorRequest {
        past_events: vec![started("past-one"), started("past-two")],
        new_events: vec![started("new-one")],
        ..Default::default()
    };
    let mut state = OrchestrationState {
        input: external("state-input"),
        output: external("state-output"),
        custom_status: external("state-status"),
        ..Default::default()
    };
    let mut entity = EntityBatchRequest {
        entity_state: external("entity-state"),
        operations: ["entity-one", "entity-two"]
            .map(|s| OperationRequest {
                input: external(s),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    };
    codec.hydrate(&mut request).unwrap();
    codec.hydrate(&mut state).unwrap();
    codec.hydrate(&mut entity).unwrap();
    for (event, s) in request
        .past_events
        .iter()
        .chain(&request.new_events)
        .zip(["past-one", "past-two", "new-one"])
    {
        let Some(Event::ExecutionStarted(start)) = &event.event_type else {
            panic!()
        };
        assert_eq!(start.input.as_deref(), Some(s));
    }
    assert_eq!(state.input.as_deref(), Some("state-input"));
    assert_eq!(state.output.as_deref(), Some("state-output"));
    assert_eq!(state.custom_status.as_deref(), Some("state-status"));
    assert_eq!(entity.entity_state.as_deref(), Some("entity-state"));
    assert_eq!(entity.operations[0].input.as_deref(), Some("entity-one"));
    assert_eq!(entity.operations[1].input.as_deref(), Some("entity-two"));
}

#[test]
fn compact_failure_details_are_permanent_bounded_and_valid_utf8() {
    let detail = PayloadError::InvalidReference
        .failure_details(&"é".repeat(4096))
        .unwrap();
    assert!(detail.is_non_retriable);
    assert_eq!(detail.error_type, "LargePayloadPermanentFailure");
    assert_eq!(detail.error_message, "é".repeat(512));
    assert!(detail.inner_failure.is_none());
    let error = PayloadError::Integrity;
    let detail = error
        .failure_details(&format!("a{}", "😀".repeat(300)))
        .unwrap();
    assert_eq!(detail.error_message, format!("a{}", "😀".repeat(255)));
    assert!(!PayloadError::Unsupported.is_permanent());
    assert!(
        PayloadError::Cancelled(Arc::new(io::Error::other("cancelled upload")))
            .failure_details("cancelled")
            .is_none()
    );
}

#[derive(Default)]
struct Log {
    calls: usize,
    uploads: Vec<(String, Vec<u8>, Option<String>)>,
}

#[derive(Default)]
struct Fake {
    log: Mutex<Log>,
    fail: Option<(usize, PayloadError)>,
}

impl PayloadPolicy for Fake {
    fn format(&self) -> StorageFormat {
        StorageFormat::Python
    }
    fn recognizes(&self, token: &str) -> bool {
        token.starts_with(PREFIX)
    }
    fn validate_token(&self, token: &str) -> Result<(), PayloadError> {
        if self.recognizes(token) && token.len() > PREFIX.len() {
            Ok(())
        } else {
            Err(PayloadError::InvalidReference)
        }
    }
}

impl PayloadStore for Fake {
    fn upload(&self, bytes: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        let mut log = self.log.lock().unwrap();
        log.calls += 1;
        if let Some((at, error)) = &self.fail
            && *at == log.calls
        {
            return Err(match error {
                PayloadError::Store(e) => PayloadError::Store(e.clone()),
                PayloadError::Cancelled(e) => PayloadError::Cancelled(e.clone()),
                _ => panic!("invalid fixture"),
            });
        }
        let token = format!("{PREFIX}blob-{}", log.calls);
        log.uploads
            .push((token.clone(), bytes.to_vec(), id.map(str::to_owned)));
        Ok(token)
    }

    fn download(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        let log = self.log.lock().unwrap();
        let data = &log
            .uploads
            .iter()
            .find(|entry| entry.0 == token)
            .ok_or(PayloadError::InvalidReference)?
            .1;
        assert!(data.len() <= limit);
        Ok(data.clone())
    }
}

impl AsyncPayloadStore for Fake {
    async fn upload_async(&self, bytes: &[u8], id: Option<&str>) -> Result<String, PayloadError> {
        self.upload(bytes, id)
    }
    async fn download_async(&self, token: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.download(token, limit)
    }
}

async fn run<M: PayloadFields>(
    asynchronous: bool,
    codec: &PayloadCodec<'_, Fake>,
    message: &mut M,
    id: Option<&str>,
) -> Result<(), PayloadError> {
    if asynchronous {
        codec.externalize_async(message, id).await
    } else {
        codec.externalize(message, id)
    }
}

fn create(instance: &str, input: String) -> CreateInstanceRequest {
    CreateInstanceRequest {
        instance_id: instance.into(),
        name: "MyOrch".into(),
        input: Some(input),
        ..Default::default()
    }
}

#[test]
fn inline_and_external_create_requests_keep_their_wire_values() {
    for (threshold, text) in [(1000, "short"), (10, "")] {
        let store = Fake::default();
        let mut req = create("test-1", text.into());
        PayloadCodec::new(Some(&store), threshold, 0)
            .unwrap()
            .externalize(&mut req, Some("test-1"))
            .unwrap();
        assert_eq!(req.input.as_deref(), Some(text));
        assert!(store.log.lock().unwrap().uploads.is_empty());
    }
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
    let mut req = create("test-1", "x".repeat(200));
    codec.externalize(&mut req, Some("test-1")).unwrap();
    let token = req.input.unwrap();
    assert!(token.starts_with(PREFIX));
    assert_eq!(store.download(&token, 200).unwrap(), vec![b'x'; 200]);

    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 50).unwrap();
    let token = format!("{PREFIX}existing-blob");
    store
        .log
        .lock()
        .unwrap()
        .uploads
        .push((token.clone(), b"some data".to_vec(), None));
    let mut req = create("test-1", token.clone());
    codec.externalize(&mut req, Some("test-1")).unwrap();
    assert_eq!(req.input, Some(token));
    assert_eq!(store.log.lock().unwrap().uploads.len(), 1);
    let mut req = create("test-1", "x".repeat(100));
    let error = codec.externalize(&mut req, Some("test-1")).unwrap_err();
    assert!(matches!(
        error,
        PayloadError::TooLarge {
            size: 100,
            maximum: 50
        }
    ));
    assert!(error.to_string().contains("exceeds the maximum"));
    assert_eq!(store.log.lock().unwrap().calls, 0);
}

#[tokio::test]
async fn sync_and_async_round_trips_preserve_tokens_above_the_cap() {
    for (asynchronous, id, text) in [
        (false, "rt-1", "round trip payload "),
        (true, "async-1", "async round trip "),
    ] {
        let store = Fake::default();
        let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
        let original = text.repeat(20);
        let mut req = create(id, original.clone());
        run(asynchronous, &codec, &mut req, Some(id)).await.unwrap();
        assert!(req.input.as_ref().unwrap().starts_with(PREFIX));
        assert_ne!(req.input.as_ref().unwrap(), &original);
        if asynchronous {
            codec.hydrate_async(&mut req).await.unwrap();
        } else {
            codec.hydrate(&mut req).unwrap();
        }
        assert_eq!(req.input, Some(original));

        let store = Fake::default();
        let codec = PayloadCodec::new(Some(&store), 1, 10).unwrap();
        let token = format!("{PREFIX}existing-blob");
        assert!(token.len() > 10);
        let mut req = CreateInstanceRequest {
            input: Some(token.clone()),
            ..Default::default()
        };
        run(asynchronous, &codec, &mut req, None).await.unwrap();
        assert_eq!(req.input, Some(token));
        req.input = Some("x".repeat(11));
        assert!(matches!(
            run(asynchronous, &codec, &mut req, None).await,
            Err(PayloadError::TooLarge {
                size: 11,
                maximum: 10
            })
        ));
        assert!(store.log.lock().unwrap().uploads.is_empty());
    }
}

async fn oversized<M: Message + PayloadFields>(
    mut message: M,
    asynchronous: bool,
    upload_fails: bool,
    id: Option<&str>,
) {
    let store = Fake {
        fail: upload_fails.then(|| {
            (
                1,
                PayloadError::Store(Arc::new(io::Error::other("must not upload"))),
            )
        }),
        ..Default::default()
    };
    let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
    let before = message.encode_to_vec();
    let error = run(asynchronous, &codec, &mut message, id)
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "Payload size 33 bytes exceeds the maximum allowed size of 32 bytes."
    );
    assert!(matches!(
        error,
        PayloadError::TooLarge {
            size: 33,
            maximum: 32
        }
    ));
    assert_eq!(message.encode_to_vec(), before);
    let log = store.log.lock().unwrap();
    assert_eq!(log.calls, 0);
    assert!(log.uploads.is_empty());
}

#[tokio::test]
async fn later_oversize_prevents_every_upload_and_mutation() {
    let id = "size-preflight";
    for asynchronous in [false, true] {
        for fails in [false, true] {
            let a = "a".repeat(20);
            let b = "b".repeat(33);
            let event = HistoryEvent {
                event_id: 2,
                event_type: Some(Event::EventRaised(EventRaisedEvent {
                    name: "event".into(),
                    input: Some(b.clone()),
                })),
                ..Default::default()
            };
            for actions in [
                vec![schedule(1, Some(a.clone())), schedule(2, Some(b.clone()))],
                vec![action(
                    1,
                    Action::CompleteOrchestration(CompleteOrchestrationAction {
                        result: Some(a.clone()),
                        carryover_events: vec![event],
                        ..Default::default()
                    }),
                )],
            ] {
                oversized(
                    OrchestratorResponse {
                        instance_id: id.into(),
                        actions,
                        ..Default::default()
                    },
                    asynchronous,
                    fails,
                    Some(id),
                )
                .await;
            }
            for result in [
                EntityBatchResult {
                    results: vec![success(a.clone()), success(b.clone())],
                    ..Default::default()
                },
                EntityBatchResult {
                    results: vec![success(a.clone())],
                    actions: vec![signal(&a)],
                    entity_state: Some(b),
                    ..Default::default()
                },
            ] {
                oversized(result, asynchronous, fails, Some(id)).await;
            }
        }
    }
}

#[tokio::test]
async fn utf8_threshold_and_maximum_use_bytes() {
    for asynchronous in [false, true] {
        for text in ["a".repeat(33), "é".repeat(16) + "a", "😀".repeat(8) + "a"] {
            oversized(
                OrchestrationState {
                    input: Some("a".repeat(20)),
                    output: Some(text),
                    ..Default::default()
                },
                asynchronous,
                false,
                None,
            )
            .await;
        }
        for text in [
            "a".repeat(7),
            "a".repeat(8),
            "a".repeat(9),
            "a".repeat(32),
            "é".repeat(4),
            "é".repeat(4) + "a",
            "é".repeat(16),
            "😀".repeat(8),
        ] {
            let store = Fake::default();
            let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
            let mut response = ActivityResponse {
                result: Some(text.clone()),
                ..Default::default()
            };
            run(asynchronous, &codec, &mut response, None)
                .await
                .unwrap();
            let value = response.result.unwrap();
            if text.len() > 8 {
                assert_eq!(store.download(&value, 32).unwrap(), text.as_bytes());
                assert_eq!(store.log.lock().unwrap().uploads.len(), 1);
            } else {
                assert_eq!(value, text);
                assert!(store.log.lock().unwrap().uploads.is_empty());
            }
        }
        let store = Fake::default();
        let codec = PayloadCodec::new(Some(&store), 32, 8).unwrap();
        let mut response = ActivityResponse {
            result: Some("a".repeat(20)),
            ..Default::default()
        };
        let before = response.encode_to_vec();
        run(asynchronous, &codec, &mut response, None)
            .await
            .unwrap();
        assert_eq!(response.encode_to_vec(), before);
        assert!(store.log.lock().unwrap().uploads.is_empty());
    }
}

#[tokio::test]
async fn ordered_uploads_preserve_ids_tokens_and_wrapper_presence() {
    for asynchronous in [false, true] {
        let store = Fake::default();
        let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
        let token = format!("{PREFIX}existing-blob");
        let mut response = OrchestratorResponse {
            actions: vec![
                schedule(1, Some("a".repeat(20))),
                schedule(2, Some("é".repeat(16))),
                schedule(3, Some(token.clone())),
                schedule(4, Some(String::new())),
                schedule(5, None),
            ],
            ..Default::default()
        };
        let id = Some("size-preflight");
        run(asynchronous, &codec, &mut response, id).await.unwrap();
        let values = response
            .actions
            .iter()
            .map(|action| {
                let Some(Action::ScheduleTask(task)) = &action.orchestrator_action_type else {
                    panic!()
                };
                task.input.as_deref()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                Some("blob:v1:test-container:blob-1"),
                Some("blob:v1:test-container:blob-2"),
                Some(token.as_str()),
                Some(""),
                None
            ]
        );
        let before = response.encode_to_vec();
        run(asynchronous, &codec, &mut response, None)
            .await
            .unwrap();
        assert_eq!(response.encode_to_vec(), before);
        let log = store.log.lock().unwrap();
        assert_eq!(log.calls, 2);
        assert_eq!(log.uploads.len(), 2);
        assert_eq!(log.uploads[0].1, vec![b'a'; 20]);
        assert_eq!(log.uploads[1].1, "é".repeat(16).as_bytes());
        for (_, _, instance) in &log.uploads {
            assert_eq!(instance.as_deref(), id);
        }
    }
}

fn failed_store(at: usize, message: &str, cancelled: bool) -> (Fake, Arc<io::Error>) {
    let kind = match message {
        "store error" | "custom store failure" => io::ErrorKind::InvalidInput,
        _ if cancelled => io::ErrorKind::Interrupted,
        _ => io::ErrorKind::Other,
    };
    let error = Arc::new(io::Error::new(kind, message.to_owned()));
    let fault = if cancelled {
        PayloadError::Cancelled(error.clone())
    } else {
        PayloadError::Store(error.clone())
    };
    (
        Fake {
            fail: Some((at, fault)),
            ..Default::default()
        },
        error,
    )
}

fn check_source(error: &PayloadError, source: &io::Error) {
    use std::error::Error;
    assert!(std::ptr::eq(
        error.source().unwrap().downcast_ref::<io::Error>().unwrap(),
        source
    ));
    assert!(!error.is_permanent());
}

#[tokio::test]
async fn failed_upload_preserves_prior_success_and_propagates_source() {
    for asynchronous in [false, true] {
        for message in ["storage failure", "custom store failure"] {
            let (store, cause) = failed_store(2, message, false);
            let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
            let mut state = OrchestrationState {
                input: Some("a".repeat(20)),
                output: Some("b".repeat(20)),
                ..Default::default()
            };
            let error = run(asynchronous, &codec, &mut state, None)
                .await
                .unwrap_err();
            check_source(&error, &cause);
            let log = store.log.lock().unwrap();
            assert_eq!(log.calls, 2);
            assert_eq!(log.uploads.len(), 1);
            assert!(store.recognizes(state.input.as_deref().unwrap()));
            assert_eq!(state.output, Some("b".repeat(20)));
        }
    }
}

#[tokio::test]
async fn async_cancellation_and_failure_stop_before_mutation() {
    for (message, cancelled) in [("unavailable", false), ("store error", false), ("", true)] {
        let (store, cause) = failed_store(1, message, cancelled);
        let codec = PayloadCodec::new(Some(&store), 1, 0).unwrap();
        let mut req = CreateInstanceRequest {
            input: Some("large enough".into()),
            ..Default::default()
        };
        let error = codec.externalize_async(&mut req, None).await.unwrap_err();
        assert_eq!(matches!(error, PayloadError::Cancelled(_)), cancelled);
        check_source(&error, &cause);
        assert_eq!(req.input.as_deref(), Some("large enough"));
    }
    let (store, cause) = failed_store(1, "cancelled upload", true);
    let codec = PayloadCodec::new(Some(&store), 8, 32).unwrap();
    let mut state = OrchestrationState {
        input: Some("a".repeat(20)),
        output: Some("b".repeat(20)),
        ..Default::default()
    };
    let before = state.encode_to_vec();
    let error = codec.externalize_async(&mut state, None).await.unwrap_err();
    assert!(matches!(error, PayloadError::Cancelled(_)));
    check_source(&error, &cause);
    assert_eq!(state.encode_to_vec(), before);
    let log = store.log.lock().unwrap();
    assert_eq!(log.calls, 1);
    assert!(log.uploads.is_empty());
}

#[test]
fn nested_history_activity_and_action_payloads_are_replaced() {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
    let mut request = OrchestratorRequest {
        instance_id: "test-1".into(),
        new_events: vec![history(Event::ExecutionStarted(ExecutionStartedEvent {
            name: "MyOrch".into(),
            input: Some("y".repeat(200)),
            ..Default::default()
        }))],
        ..Default::default()
    };
    codec.externalize(&mut request, Some("test-1")).unwrap();
    let Some(Event::ExecutionStarted(start)) = &request.new_events[0].event_type else {
        panic!()
    };
    assert!(start.input.as_deref().unwrap().starts_with(PREFIX));

    let mut response = OrchestratorResponse {
        instance_id: "test-1".into(),
        actions: vec![action(
            1,
            Action::CompleteOrchestration(CompleteOrchestrationAction {
                orchestration_status: OrchestrationStatus::Completed.into(),
                result: Some("z".repeat(200)),
                ..Default::default()
            }),
        )],
        ..Default::default()
    };
    codec.externalize(&mut response, Some("test-1")).unwrap();
    let Some(Action::CompleteOrchestration(done)) = &response.actions[0].orchestrator_action_type
    else {
        panic!()
    };
    assert!(done.result.as_deref().unwrap().starts_with(PREFIX));

    response.instance_id = "source".into();
    response.actions = vec![action(
        1,
        Action::SendEvent(SendEventAction {
            instance: Some(OrchestrationInstance {
                instance_id: "target".into(),
                execution_id: None,
            }),
            name: "Approval".into(),
            data: Some("e".repeat(200)),
        }),
    )];
    codec.externalize(&mut response, Some("source")).unwrap();
    let Some(Action::SendEvent(send)) = &response.actions[0].orchestrator_action_type else {
        panic!()
    };
    assert!(send.data.as_deref().unwrap().starts_with(PREFIX));

    let mut activity = ActivityResponse {
        instance_id: "test-1".into(),
        task_id: 42,
        result: Some("a".repeat(200)),
        ..Default::default()
    };
    codec.externalize(&mut activity, Some("test-1")).unwrap();
    assert!(activity.result.as_deref().unwrap().starts_with(PREFIX));
}

#[test]
fn activity_and_history_hydration_preserve_plain_strings() {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
    let mut req = ActivityRequest {
        name: "MyActivity".into(),
        input: Some(store.upload(b"original data here", None).unwrap()),
        ..Default::default()
    };
    codec.hydrate(&mut req).unwrap();
    assert_eq!(req.input.as_deref(), Some("original data here"));
    req.input = Some("just a normal string".into());
    codec.hydrate(&mut req).unwrap();
    assert_eq!(req.input.as_deref(), Some("just a normal string"));
    let mut req = OrchestratorRequest {
        instance_id: "test-1".into(),
        past_events: vec![history(Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: 5,
            result: Some(store.upload(b"nested payload content", None).unwrap()),
        }))],
        ..Default::default()
    };
    codec.hydrate(&mut req).unwrap();
    let Some(Event::TaskCompleted(task)) = &req.past_events[0].event_type else {
        panic!()
    };
    assert_eq!(task.result.as_deref(), Some("nested payload content"));
}

#[test]
fn termination_and_entity_signals_store_the_original_bytes() {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
    let mut terminate = TerminateRequest {
        instance_id: "term-1".into(),
        output: Some("t".repeat(200)),
        recursive: true,
    };
    let mut signal = SignalEntityRequest {
        instance_id: "entity-1".into(),
        name: "MyOp".into(),
        input: Some("e".repeat(200)),
        ..Default::default()
    };
    codec.externalize(&mut terminate, Some("term-1")).unwrap();
    codec.externalize(&mut signal, Some("entity-1")).unwrap();
    for (value, byte) in [(terminate.output, b't'), (signal.input, b'e')] {
        let token = value.unwrap();
        assert!(token.starts_with(PREFIX));
        assert_eq!(store.download(&token, 200).unwrap(), vec![byte; 200]);
    }
}

#[test]
fn get_and_query_responses_hydrate_instance_and_entity_data() {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 10, 0).unwrap();
    let token = |data: &str| Some(store.upload(data.as_bytes(), None).unwrap());
    let mut get = GetInstanceResponse {
        exists: true,
        orchestration_state: Some(OrchestrationState {
            instance_id: "test-1".into(),
            name: "MyOrch".into(),
            input: token("large input data"),
            output: token("large output data"),
            ..Default::default()
        }),
    };
    codec.hydrate(&mut get).unwrap();
    let state = get.orchestration_state.unwrap();
    assert_eq!(state.input.as_deref(), Some("large input data"));
    assert_eq!(state.output.as_deref(), Some("large output data"));
    let mut query = QueryInstancesResponse {
        orchestration_state: vec![OrchestrationState {
            instance_id: "q-1".into(),
            name: "Orch".into(),
            input: token("query result input payload"),
            output: token("query result output payload"),
            ..Default::default()
        }],
        continuation_token: token("preserve this token"),
    };
    let cursor = query.continuation_token.clone();
    codec.hydrate(&mut query).unwrap();
    assert_eq!(
        query.orchestration_state[0].input.as_deref(),
        Some("query result input payload")
    );
    assert_eq!(
        query.orchestration_state[0].output.as_deref(),
        Some("query result output payload")
    );
    assert_eq!(query.continuation_token, cursor);
    let mut get = GetEntityResponse {
        exists: true,
        entity: Some(EntityMetadata {
            instance_id: "ent-1".into(),
            serialized_state: token("large entity state data"),
            ..Default::default()
        }),
    };
    codec.hydrate(&mut get).unwrap();
    assert_eq!(
        get.entity.unwrap().serialized_state.as_deref(),
        Some("large entity state data")
    );
    let mut query = QueryEntitiesResponse {
        entities: vec![EntityMetadata {
            instance_id: "ent-q-1".into(),
            serialized_state: token("queried entity state"),
            ..Default::default()
        }],
        ..Default::default()
    };
    codec.hydrate(&mut query).unwrap();
    assert_eq!(
        query.entities[0].serialized_state.as_deref(),
        Some("queried entity state")
    );
}

#[test]
fn entity_resolution_reports_the_first_error_in_go_field_order() {
    let store = MemoryStore::default();
    let codec = PayloadCodec::new(Some(&store), 1, 1024).unwrap();
    let mut request = EntityBatchRequest {
        entity_state: Some("state".into()),
        operations: ["first", "second"]
            .map(|s| OperationRequest {
                input: Some(s.into()),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    };
    codec.externalize(&mut request, None).unwrap();
    let locations = ["state", "first", "second"].map(|s| store.upload(s.as_bytes(), None).unwrap());
    let failures = [
        "entity state field",
        "first operation field",
        "second operation field",
    ]
    .map(|s| Arc::new(io::Error::other(s)));
    for first in [0, 1] {
        let error = codec
            .hydrate_with(&mut request.clone(), |location, limit| {
                let i = locations.iter().position(|s| s == location).unwrap();
                if i >= first {
                    Err(PayloadError::Store(failures[i].clone()))
                } else {
                    store.download(location, limit)
                }
            })
            .unwrap_err();
        check_source(&error, &failures[first]);
    }
}

#[test]
fn python_uses_protobuf_order_for_results_actions_and_state() {
    let store = Fake::default();
    let codec = PayloadCodec::new(Some(&store), 1, 32).unwrap();
    let mut result = EntityBatchResult {
        entity_state: Some("state".into()),
        actions: vec![signal("signal")],
        results: vec![success("result".into())],
        ..Default::default()
    };
    codec.externalize(&mut result, None).unwrap();
    let mut response = OrchestratorResponse {
        custom_status: Some("status".into()),
        actions: vec![schedule(1, Some("task".into()))],
        ..Default::default()
    };
    codec.externalize(&mut response, None).unwrap();
    let log = store.log.lock().unwrap();
    let values = log
        .uploads
        .iter()
        .map(|(_, v, _)| std::str::from_utf8(v).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values, ["result", "signal", "state", "task", "status"]);
}

#[test]
fn disabled_codec_rejects_reserved_custom_status_and_skips_inline_data() {
    let mut response = OrchestratorResponse {
        custom_status: Some(NATIVE.into()),
        ..Default::default()
    };
    let codec = PayloadCodec::disabled();
    assert!(matches!(
        codec.externalize(&mut response, None),
        Err(PayloadError::Unsupported)
    ));
    response.custom_status = Some("ordinary".into());
    codec.externalize(&mut response, None).unwrap();
    assert_eq!(response.custom_status.as_deref(), Some("ordinary"));
}

#[test]
fn raw_empty_and_typed_json_null_are_distinct_from_absence() {
    let mut field = Some("previous".into());
    Payload::<()>::Raw(String::new())
        .write_json(&mut field)
        .unwrap();
    assert_eq!(field.as_deref(), Some(""));
    Payload::Typed(None::<u32>).write_json(&mut field).unwrap();
    assert_eq!(field.as_deref(), Some("null"));
    let err = Payload::Typed(3).write_with(&mut field, |_| Err(PayloadError::EmptyEncoding));
    assert!(err.is_err());
    assert_eq!(field.as_deref(), Some("null"));
    Payload::<()>::Absent
        .write_with(&mut field, |_| panic!())
        .unwrap();
    assert!(field.is_none());
    assert_eq!(
        encode_json("<>&\u{2028}\u{2029}").unwrap(),
        r#""\u003c\u003e\u0026\u2028\u2029""#
    );
    assert!(matches!(
        MemoryStore::new(4).upload(b"12345", None),
        Err(PayloadError::TooLarge { .. })
    ));
}

mod files {
    use super::*;
    use durabletask::payload::FileStore;
    use std::{fs, path::PathBuf};

    struct Directory(PathBuf);

    impl Directory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("durabletask-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn file_store_bounds_reads_and_roundtrips_across_reopen() -> anyhow::Result<()> {
        let dir = Directory::new();
        let root = dir.0.join("files");
        let store = FileStore::new(&root, 8)?;
        let location = store.upload(b"payload", None)?;
        assert_eq!(store.download(&location, 8)?, b"payload");
        assert!(matches!(
            store.upload(b"too-large", None),
            Err(PayloadError::TooLarge { .. })
        ));
        assert!(matches!(
            store.download(&location, 6),
            Err(PayloadError::TooLarge { .. })
        ));
        for invalid in [
            "file://sha256/not-a-hash",
            "file://sha256/../../data",
            "memory://sha256/bad",
        ] {
            assert!(matches!(
                store.download(invalid, 8),
                Err(PayloadError::InvalidReference)
            ));
        }
        let mut field = Some("payload".to_owned());
        PayloadCodec::new(Some(&store), 1, 8)?.externalize(&mut field, None)?;
        assert_ne!(field.as_deref(), Some("payload"));
        let reopened = FileStore::new(&root, 8)?;
        PayloadCodec::new(Some(&reopened), 1, 8)?.hydrate(&mut field)?;
        assert_eq!(field.as_deref(), Some("payload"));
        assert_eq!(fs::read_dir(root)?.count(), 1);
        Ok(())
    }

    #[test]
    fn file_store_repairs_every_corrupt_value_before_reuse() -> anyhow::Result<()> {
        let dir = Directory::new();
        let store = FileStore::new(&dir.0, 64)?;
        let id = store.upload(b"payload", None)?;
        let digest = id.strip_prefix("file://sha256/").unwrap();
        let file = dir.0.join(format!("{digest}.payload"));
        for altered in [
            "changed",
            "short",
            "",
            "payload with appended bytes",
            &"x".repeat(65),
        ] {
            fs::write(&file, altered)?;
            assert!(matches!(
                store.download(&id, 64),
                Err(PayloadError::TooLarge { .. } | PayloadError::Integrity)
            ));
            assert_eq!(store.upload(b"payload", None)?, id);
            assert_eq!(store.download(&id, 64)?, b"payload");
        }
        assert_eq!(fs::read_dir(&dir.0)?.count(), 1);
        #[cfg(unix)]
        {
            fs::remove_file(&file)?;
            let other = dir.0.join("other");
            fs::write(&other, "payload")?;
            std::os::unix::fs::symlink(&other, &file)?;
            assert!(store.download(&id, 64).is_err());
            assert!(store.upload(b"payload", None).is_err());
            assert_eq!(fs::read(&other)?, b"payload");
        }
        Ok(())
    }

    #[test]
    fn file_store_reuses_verified_files_and_honors_read_cancellation() -> anyhow::Result<()> {
        let dir = Directory::new();
        let store = FileStore::new(&dir.0, 0)?;
        for content in ["", "payload"] {
            let id = store.upload(content.as_bytes(), None)?;
            assert_eq!(store.upload(content.as_bytes(), None)?, id);
            assert_eq!(store.download(&id, 64)?, content.as_bytes());
            assert!(matches!(
                store.download_while(&id, 64, || false),
                Err(PayloadError::Cancelled(_))
            ));
        }
        assert_eq!(fs::read_dir(&dir.0)?.count(), 2);
        Ok(())
    }
}
