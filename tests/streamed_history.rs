//! Worker delivery boundaries from durabletask-go/client/grpc_worker_{transport_,}test.go.

use durabletask::{
    Context, Workflow, replay_turn,
    resilience::WorkerPolicy,
    streamed_history::{
        HeldLocks, HistoryStream, StreamError, WorkerLimits, bound_completion, fail_completion,
    },
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Entity, *,
    },
};
use prost::Message;
use serde_json::{Value, json};
use tonic::{Code, Status};

struct Chunks<I>(I);

impl<I: Iterator<Item = Result<HistoryChunk, Status>> + Send> HistoryStream for Chunks<I> {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
        self.0.next().transpose()
    }
}

fn delivery() -> OrchestratorRequest {
    OrchestratorRequest {
        instance_id: "instance".into(),
        requires_history_streaming: true,
        ..Default::default()
    }
}

fn chunk(ids: &[i32]) -> HistoryChunk {
    HistoryChunk {
        events: ids
            .iter()
            .map(|&event_id| HistoryEvent {
                event_id,
                ..Default::default()
            })
            .collect(),
    }
}

async fn read(
    limits: WorkerLimits,
    chunks: impl IntoIterator<Item = Result<HistoryChunk, Status>, IntoIter: Send>,
) -> Result<OrchestratorRequest, StreamError> {
    limits
        .assemble(delivery(), WorkerPolicy::default(), |body| async move {
            assert_eq!(body.instance_id, "instance");
            assert_eq!(body.execution_id, None);
            assert!(body.for_work_item_processing);
            Ok(Chunks(chunks.into_iter()))
        })
        .await
}

#[test]
fn worker_limits_reject_invalid_values_and_only_reduce_send_budget() {
    let limits = WorkerLimits::default();
    assert_eq!(limits.max_events(), 100_000);
    assert_eq!(limits.max_bytes(), 64 * 1024 * 1024);
    assert_eq!(limits.completion_bytes(), 4_089_446);
    for value in [0, 1_000_001] {
        assert!(limits.with_max_events(value).is_err());
    }
    for value in [0, 1_073_741_825] {
        assert!(limits.with_max_bytes(value).is_err());
    }
    for value in [64 * 1024 - 1, 4_089_447] {
        assert!(limits.with_completion_bytes(value).is_err());
    }
    let limits = limits
        .with_max_events(1_000_000)
        .unwrap()
        .with_max_bytes(1_073_741_824)
        .unwrap()
        .with_completion_bytes(64 * 1024)
        .unwrap()
        .with_completion_bytes(4_089_446)
        .unwrap();
    assert_eq!(limits.completion_bytes(), 64 * 1024);
}

#[tokio::test]
async fn rejects_the_first_chunk_above_each_budget() {
    let limits = WorkerLimits::default();
    let events = [Ok(chunk(&[1, 2])), Ok(chunk(&[3]))];
    let bytes = [Ok(chunk(&[1]))];
    for (config, chunks, message) in [
        (
            limits.with_max_events(2).unwrap(),
            events.to_vec(),
            "2 events",
        ),
        (limits.with_max_bytes(1).unwrap(), bytes.to_vec(), "1 bytes"),
    ] {
        let chunks = chunks
            .into_iter()
            .chain(std::iter::once_with(|| panic!("read past limit")));
        let err = read(config, chunks).await.unwrap_err();
        assert!(err.is_history_limit());
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(err.to_string().contains(message));
    }
}

#[tokio::test]
async fn byte_limit_includes_each_protobuf_envelope_and_accepts_exact_fit() {
    let first = chunk(&[1]);
    let second = chunk(&[2]);
    assert_eq!(first.events[0].encoded_len(), 2);
    assert_eq!(first.encoded_len(), 4);
    let limits = WorkerLimits::default().with_max_events(2).unwrap();
    let chunks = [Ok(first), Ok(chunk(&[])), Ok(second)];
    let exact = read(limits.with_max_bytes(8).unwrap(), chunks.clone())
        .await
        .unwrap();
    assert_eq!(exact.past_events, chunk(&[1, 2]).events);
    let err = read(limits.with_max_bytes(7).unwrap(), chunks)
        .await
        .unwrap_err();
    assert!(matches!(err, StreamError::Bytes(7)));
    let mut empty = delivery();
    empty.requires_history_streaming = false;
    assert_eq!(read(limits, []).await.unwrap(), empty);
}

#[tokio::test]
async fn many_small_chunks_keep_service_order() {
    let history = (0..20_000).map(|id| Ok(chunk(&[id])));
    let output = read(WorkerLimits::default(), history).await.unwrap();
    assert_eq!(output.past_events.len(), 20_000);
    for (expected, event) in (0..20_000).zip(&output.past_events) {
        assert_eq!(event.event_id, expected);
    }
}

struct Signals;

impl Workflow for Signals {
    const NAME: &'static str = "signals";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> anyhow::Result<Value> {
        let first = ctx.wait_event("signal")?;
        ctx.set_status(json!({"first": first}));
        Ok(json!([input, first, ctx.wait_event("signal")?]))
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> anyhow::Result<Value> {
        unreachable!()
    }
}

fn signals() -> OrchestratorRequest {
    let record = |event_type| HistoryEvent {
        event_type: Some(event_type),
        ..Default::default()
    };
    let signal = |value: &str| {
        record(Event::EventRaised(EventRaisedEvent {
            name: "signal".into(),
            input: Some(json!(value).to_string()),
        }))
    };
    let start = record(Event::ExecutionStarted(ExecutionStartedEvent {
        name: "signals".into(),
        version: Some("1".into()),
        input: Some("17".into()),
        orchestration_instance: Some(OrchestrationInstance {
            instance_id: "instance".into(),
            execution_id: Some("execution".into()),
        }),
        ..Default::default()
    }));
    OrchestratorRequest {
        instance_id: "instance".into(),
        execution_id: Some("execution".into()),
        past_events: vec![start, signal("past")],
        new_events: vec![signal("new")],
        entity_parameters: Some(OrchestratorEntityParameters::default()),
        orchestration_trace_context: Some(OrchestrationTraceContext {
            span_id: Some("0123456789abcdef".into()),
            ..Default::default()
        }),
        properties: [("test".into(), prost_types::Value::default())].into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn streamed_and_inline_replay_make_the_same_wait_and_completion_decisions() {
    let limits = WorkerLimits::default();
    let policy = WorkerPolicy::default();
    for waiting in [true, false] {
        let mut inline = signals();
        if waiting {
            inline.new_events.clear();
        }
        let untouched = limits
            .assemble(inline.clone(), policy, |_| async {
                Err::<Chunks<std::iter::Empty<Result<HistoryChunk, Status>>>, _>(
                    Status::internal("inline history must not open a stream").into(),
                )
            })
            .await
            .unwrap();
        assert_eq!(untouched, inline);
        let expected = replay_turn(&Signals, untouched).unwrap();
        let mut streamed = inline.clone();
        streamed.requires_history_streaming = true;
        let past = std::mem::replace(&mut streamed.past_events, chunk(&[99]).events);
        let assembled = limits
            .assemble(streamed, policy, |body| async move {
                assert_eq!(
                    body,
                    StreamInstanceHistoryRequest {
                        instance_id: "instance".into(),
                        execution_id: Some("execution".into()),
                        for_work_item_processing: true,
                    }
                );
                Ok(Chunks(past.into_iter().map(|event| {
                    Ok(HistoryChunk {
                        events: vec![event],
                    })
                })))
            })
            .await
            .unwrap();
        assert_eq!(assembled, inline);
        let actual = replay_turn(&Signals, assembled).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual.custom_status.as_deref(), Some(r#"{"first":"past"}"#));
        if waiting {
            assert!(actual.actions.is_empty());
        } else {
            let Some(Action::CompleteOrchestration(done)) =
                &actual.actions[0].orchestrator_action_type
            else {
                panic!("missing completion")
            };
            assert_eq!(done.result.as_deref(), Some(r#"[17,"past","new"]"#));
        }
    }
}

#[tokio::test]
async fn failed_open_or_final_status_never_dispatches_a_prefix_or_taints_the_next_item() {
    let limits = WorkerLimits::default();
    let mut request = signals();
    request.requires_history_streaming = true;
    let past = std::mem::take(&mut request.past_events);
    let mut dispatched = 0;
    for code in [Code::Unavailable, Code::Cancelled, Code::ResourceExhausted] {
        let complete_prefix = HistoryChunk {
            events: past.clone(),
        };
        let stream =
            Chunks([Ok(complete_prefix), Err(Status::new(code, "final status"))].into_iter());
        let result = limits
            .assemble(request.clone(), WorkerPolicy::default(), |_| async {
                Ok(stream)
            })
            .await
            .map(|ready| {
                dispatched += 1;
                replay_turn(&Signals, ready).unwrap()
            });
        let err = result.unwrap_err();
        assert_eq!(err.code(), code);
        assert!(!err.is_history_limit());
        let StreamError::Rpc(status) = err else {
            panic!("missing status")
        };
        assert_eq!(status.message(), "final status");
    }
    assert_eq!(dispatched, 0);
    let open_failure = limits
        .assemble(request, WorkerPolicy::default(), |_| async {
            Err::<Chunks<std::iter::Empty<Result<HistoryChunk, Status>>>, _>(
                Status::permission_denied("open failed").into(),
            )
        })
        .await
        .unwrap_err();
    assert_eq!(open_failure.code(), Code::PermissionDenied);
    let fresh = read(limits, [Ok(chunk(&[7]))]).await.unwrap();
    assert_eq!(fresh.past_events, chunk(&[7]).events);
}

#[tokio::test]
async fn silence_drops_the_partial_stream_without_returning_a_request() {
    struct Silent(
        Option<HistoryChunk>,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
    );
    impl Drop for Silent {
        fn drop(&mut self) {
            self.1.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    impl HistoryStream for Silent {
        async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
            if let Some(prefix) = self.0.take() {
                return Ok(Some(prefix));
            }
            std::future::pending().await
        }
    }
    let dropped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stream = Silent(Some(chunk(&[1])), dropped.clone());
    let policy = WorkerPolicy::new(30.0, 0.020, 5, 1.0, 30.0).unwrap();
    let err = WorkerLimits::default()
        .assemble(delivery(), policy, |_| async { Ok(stream) })
        .await
        .unwrap_err();
    assert!(matches!(err, StreamError::Silent));
    assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
}

fn schedule(id: i32, name: &str, input: String) -> OrchestratorAction {
    OrchestratorAction {
        id,
        orchestrator_action_type: Some(Action::ScheduleTask(ScheduleTaskAction {
            name: name.into(),
            input: Some(input),
            ..Default::default()
        })),
    }
}

fn response(actions: Vec<OrchestratorAction>) -> OrchestratorResponse {
    OrchestratorResponse {
        instance_id: "instance".into(),
        completion_token: "token".into(),
        actions,
        ..Default::default()
    }
}

fn failure(action: &OrchestratorAction) -> &TaskFailureDetails {
    let Some(Action::CompleteOrchestration(done)) = &action.orchestrator_action_type else {
        panic!("expected a terminal failure")
    };
    assert_eq!(action.id, -1);
    assert_eq!(
        done.orchestration_status,
        i32::from(OrchestrationStatus::Failed)
    );
    let details = done.failure_details.as_ref().unwrap();
    assert_eq!(details.error_type, "OrchestratorResponseTooLarge");
    assert!(details.is_non_retriable);
    details
}

#[test]
fn fitting_response_preserves_the_original_action_storage() {
    let original = response(vec![schedule(1, "small", "input".into())]);
    let expected = original.clone();
    let address = original.actions.as_ptr();
    let bounded = WorkerLimits::default()
        .complete(original, HeldLocks::default())
        .unwrap();
    assert_eq!(bounded.dropped_unlocks, 0);
    assert_eq!(bounded.response.actions.as_ptr(), address);
    assert_eq!(bounded.response, expected);
    let exact = expected.encoded_len();
    assert_eq!(
        bound_completion(bounded.response, exact, HeldLocks::default())
            .unwrap()
            .response,
        expected
    );
}

#[test]
fn aggregate_fanout_fails_once_and_retains_trace_and_delivery_identity() {
    let mut original = response(vec![
        schedule(1, "one", "a".repeat(600)),
        schedule(2, "two", "b".repeat(600)),
    ]);
    original.instance_id = "fanout".into();
    original.orchestration_trace_context = Some(OrchestrationTraceContext {
        span_id: Some("0123456789abcdef".into()),
        ..Default::default()
    });
    let span = |r: &OrchestratorResponse| {
        r.orchestration_trace_context
            .as_ref()
            .unwrap()
            .span_id
            .as_ref()
            .unwrap()
            .as_ptr()
    };
    let address = span(&original);
    assert!(original.encoded_len() > 1024);
    let bounded = bound_completion(original, 1024, HeldLocks::default())
        .unwrap()
        .response;
    assert!(bounded.encoded_len() <= 1024);
    assert_eq!(bounded.instance_id, "fanout");
    assert_eq!(bounded.completion_token, "token");
    assert_eq!(span(&bounded), address);
    assert_eq!(bounded.actions.len(), 1);
    assert!(
        failure(&bounded.actions[0])
            .error_message
            .contains("reduce per-turn fan-out")
    );
}

#[test]
fn oversized_action_diagnostic_includes_its_id() {
    let original = response(vec![schedule(42, "oversized", "x".repeat(512))]);
    let bounded = bound_completion(original, 256, HeldLocks::default())
        .unwrap()
        .response;
    assert!(bounded.encoded_len() <= 256);
    let message = &failure(&bounded.actions[0]).error_message;
    assert!(message.contains("action 42"));
    assert!(message.contains("large-payload externalization"));
}

fn lock(id: i32, section: &str, entities: &[&str]) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        event_type: Some(Event::EntityLockRequested(EntityLockRequestedEvent {
            critical_section_id: section.into(),
            lock_set: entities.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn release(section: &str, target: &str) -> HistoryEvent {
    HistoryEvent {
        event_id: 2,
        event_type: Some(Event::EntityUnlockSent(EntityUnlockSentEvent {
            critical_section_id: section.into(),
            target_instance_id: Some(target.into()),
            parent_instance_id: None,
        })),
        ..Default::default()
    }
}

fn unlock(id: i32, section: &str, target: &str) -> OrchestratorAction {
    let sent = EntityUnlockSentEvent {
        critical_section_id: section.into(),
        parent_instance_id: Some("instance".into()),
        target_instance_id: Some(target.into()),
    };
    OrchestratorAction {
        id,
        orchestrator_action_type: Some(Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type: Some(Entity::EntityUnlockSent(sent)),
        })),
    }
}

fn sent(action: &OrchestratorAction) -> &EntityUnlockSentEvent {
    let Some(Action::SendEntityMessage(msg)) = &action.orchestrator_action_type else {
        panic!()
    };
    let Some(Entity::EntityUnlockSent(event)) = &msg.entity_message_type else {
        panic!()
    };
    event
}

#[test]
fn failure_preserves_explicit_unlocks_and_releases_only_outstanding_locks() {
    let past = [lock(1, "section", &["@e@a", "@e@b", "@e@c"])];
    let new = [release("section", "@e@c")];
    let emitted = unlock(7, "section", "@e@a");
    let address = sent(&emitted).critical_section_id.as_ptr();
    let original = response(vec![emitted, schedule(8, "big", "x".repeat(2048))]);
    let output = bound_completion(original, 1024, HeldLocks::capture(&past, &new)).unwrap();
    assert_eq!(output.dropped_unlocks, 0);
    assert!(output.response.encoded_len() <= 1024);
    let actions = &output.response.actions;
    assert_eq!(actions.len(), 3);
    assert_eq!(actions[0], unlock(7, "section", "@e@a"));
    assert_eq!(sent(&actions[0]).critical_section_id.as_ptr(), address);
    assert_eq!(actions[1], unlock(-1, "section", "@e@b"));
    failure(&actions[2]);
}

#[test]
fn lock_release_prefix_fits_the_encoded_budget_and_reports_omissions() {
    let ids = (0..500).map(|i| format!("@e@{i}")).collect::<Vec<_>>();
    let past = [lock(
        1,
        "section",
        &ids.iter().map(String::as_str).collect::<Vec<_>>(),
    )];
    let original = response(vec![schedule(2, "big", "x".repeat(8192))]);
    let output = bound_completion(original, 4096, HeldLocks::capture(&past, &[])).unwrap();
    assert!(output.response.encoded_len() <= 4096);
    assert!(output.dropped_unlocks > 0);
    let actions = &output.response.actions;
    assert!(actions.len() > 1);
    assert_eq!(actions.len() - 1 + output.dropped_unlocks, 500);
    for (action, target) in actions[..actions.len() - 1].iter().zip(&ids) {
        assert_eq!(sent(action).target_instance_id.as_ref(), Some(target));
    }
    failure(actions.last().unwrap());
}

#[test]
fn a_reacquired_entity_follows_the_one_already_held() {
    let history = [
        lock(1, "first", &["@e@b"]),
        release("first", "@e@b"),
        lock(3, "second", &["@e@a", "@e@b"]),
    ];
    let original = OrchestratorResponse {
        instance_id: "instance".into(),
        actions: vec![schedule(4, "big", "x".repeat(4096))],
        ..Default::default()
    };
    let details = TaskFailureDetails {
        error_type: "x".into(),
        ..Default::default()
    };
    let base = fail_completion(
        original.clone(),
        details.clone(),
        4096,
        HeldLocks::default(),
    )
    .unwrap();
    let first = unlock(-1, "second", "@e@a");
    let limit = base.response.encoded_len()
        + 1
        + prost::length_delimiter_len(first.encoded_len())
        + first.encoded_len();
    let output =
        fail_completion(original, details, limit, HeldLocks::capture(&history, &[])).unwrap();
    assert_eq!(output.dropped_unlocks, 1);
    assert_eq!(output.response.actions.len(), 2);
    assert_eq!(output.response.actions[0], first);
    assert_eq!(output.response.encoded_len(), limit);
}

#[test]
fn replacement_respects_the_token_budget_and_rejects_an_unsendable_failure() {
    let limits = WorkerLimits::default()
        .with_completion_bytes(65536)
        .unwrap();
    let mut original = response(vec![]);
    original.custom_status = Some("s".repeat(65_500));
    assert!(original.encoded_len() <= 65536);
    original.completion_token = "t".repeat(100);
    original.completion_count = 7;
    assert!(original.encoded_len() > 65536);
    let bounded = limits
        .complete(original.clone(), HeldLocks::default())
        .unwrap()
        .response;
    assert_eq!(bounded.completion_token, original.completion_token);
    assert_eq!(bounded.completion_count, 7);
    assert!(bounded.custom_status.is_none());
    failure(&bounded.actions[0]);
    original.completion_token = "t".repeat(65536);
    let err = limits.complete(original, HeldLocks::default()).unwrap_err();
    assert_eq!(err.limit, 65536);
    assert!(err.required > err.limit);
}

#[test]
fn a_rejected_rewind_never_adds_history_unlocks() {
    let past = [lock(0, "section", &["@e@a"])];
    let data = HistoryEvent {
        event_type: Some(Event::GenericEvent(GenericEvent {
            data: Some("x".repeat(2 * 65536)),
        })),
        ..Default::default()
    };
    let original = response(vec![OrchestratorAction {
        id: 0,
        orchestrator_action_type: Some(Action::RewindOrchestration(RewindOrchestrationAction {
            new_history: vec![data],
        })),
    }]);
    let output = bound_completion(original, 65536, HeldLocks::capture(&past, &[])).unwrap();
    assert_eq!(output.dropped_unlocks, 0);
    assert_eq!(output.response.actions.len(), 1);
    failure(&output.response.actions[0]);
}

fn marker(target: &str, name: &str, body: Value) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(Event::EventSent(EventSentEvent {
            instance_id: target.into(),
            name: name.into(),
            input: (!body.is_null()).then(|| body.to_string()),
        })),
        ..Default::default()
    }
}

fn reply(id: &str, body: Value) -> HistoryEvent {
    HistoryEvent {
        event_type: Some(Event::EventRaised(EventRaisedEvent {
            name: id.into(),
            input: (!body.is_null()).then(|| body.to_string()),
        })),
        ..Default::default()
    }
}

#[derive(Clone, Copy, Debug)]
enum Request {
    Native,
    LockSet,
    Bare,
}

impl Request {
    /// Ask for each entity. A bare marker can name only the first one.
    fn record(self, id: &str, entities: [&str; 2]) -> HistoryEvent {
        match self {
            Self::Native => lock(1, id, &entities),
            Self::LockSet => marker(entities[0], "op", json!({"id":id,"lockset":entities})),
            Self::Bare => marker(entities[0], "op", json!({"id":id})),
        }
    }
    fn members(self, entities: [&'static str; 2]) -> Vec<&'static str> {
        entities[..if matches!(self, Self::Bare) { 1 } else { 2 }].to_vec()
    }
    fn released(self, id: &str, entity: &str) -> HistoryEvent {
        match self {
            Self::Native => release(id, entity),
            _ => marker(entity, "release", json!({"id":id})),
        }
    }
}

// The previous section S and the next section T share @e@a. Each lock must end only with
// its own release, for each way to record it and for each time of the release of S.
#[test]
fn a_failure_unlocks_each_entity_for_every_section_that_can_hold_it() {
    const S: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b011";
    const T: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b012";
    const CALL: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b013";
    const FIRST: [&str; 2] = ["@e@a", "@e@b"];
    const NEXT: [&str; 2] = ["@e@a", "@e@c"];
    let kinds = [Request::Native, Request::LockSet, Request::Bare];
    let mut wrong = vec![];
    let mut check = |name: String,
                     history: &[HistoryEvent],
                     sent: Vec<OrchestratorAction>,
                     held: Vec<(&str, &str)>| {
        let mut expected = sent.clone();
        expected.extend(held.iter().map(|(id, entity)| unlock(-1, id, entity)));
        let right = (0..=history.len()).all(|split| {
            let (past, new) = history.split_at(split);
            let locks = HeldLocks::capture(past, new);
            let details = TaskFailureDetails::default();
            let output = fail_completion(response(sent.clone()), details, 4096, locks).unwrap();
            let (_, unlocks) = output.response.actions.split_last().unwrap();
            output.dropped_unlocks == 0 && unlocks == expected
        });
        if !right {
            wrong.push(name);
        }
    };

    for first in kinds {
        for next in kinds {
            for end in [
                "early",
                "late",
                "unnamed early",
                "unnamed late",
                "sent now",
                "none",
            ] {
                for grant in [None, Some(Value::Null), Some(json!({"result":""}))] {
                    let name = format!("{first:?} then {next:?}, release {end}, grant {grant:?}");
                    // Only the release of the shared entity can come late.
                    let mut history = vec![first.record(S, FIRST)];
                    if first.members(FIRST).len() == 2 {
                        history.push(first.released(S, "@e@b"));
                    }
                    let ended = match end {
                        "unnamed early" | "unnamed late" => marker("@e@a", "release", Value::Null),
                        _ => first.released(S, "@e@a"),
                    };
                    let request = next.record(T, NEXT);
                    match end {
                        "early" | "unnamed early" => history.extend([ended, request]),
                        "late" | "unnamed late" => history.extend([request, ended]),
                        _ => history.push(request),
                    }
                    history.extend(grant.map(|body| reply(T, body)));
                    let sent = if end == "sent now" {
                        vec![unlock(7, S, "@e@a")]
                    } else {
                        vec![]
                    };
                    // A late release without a name does not say which section ended.
                    let mut held = vec![];
                    if matches!(end, "unnamed late" | "none") {
                        held.push((S, "@e@a"));
                    }
                    held.extend(next.members(NEXT).into_iter().map(|entity| (T, entity)));
                    check(name, &history, sent, held.clone());
                    // The own release of T must not end S.
                    let own: Vec<_> = next.members(NEXT);
                    history.extend(own.iter().map(|entity| next.released(T, entity)));
                    let sent = vec![];
                    held.retain(|(id, _)| *id == S);
                    if end == "sent now" {
                        held.push((S, "@e@a"));
                    }
                    let name = format!("{first:?} then {next:?}, release {end}, T released");
                    check(name, &history, sent, held);
                }
            }
        }
    }

    // A marker without a lock set can be a call. Its reply proves nothing, so the failure
    // sends an unlock that the entity ignores.
    for section in kinds {
        for answer in [
            None,
            Some(json!({"result":"42"})),
            Some(json!({"result":""})),
        ] {
            let name = format!("{section:?}, then a call with the reply {answer:?}");
            let mut history = vec![section.record(S, FIRST), reply(S, Value::Null)];
            history.push(Request::Bare.record(CALL, FIRST));
            history.extend(answer.map(|body| reply(CALL, body)));
            let mut held: Vec<_> = section.members(FIRST).iter().map(|e| (S, *e)).collect();
            held.push((CALL, "@e@a"));
            check(name, &history, vec![], held);
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn legacy_locks_stay_held_until_their_own_release() {
    const SECTION: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b001";
    const CALL: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b002";
    const BARE: &str = "6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b003";
    let sent = |target: &str, name: &str, body: Value| HistoryEvent {
        event_type: Some(Event::EventSent(EventSentEvent {
            instance_id: target.into(),
            name: name.into(),
            input: (!body.is_null()).then(|| body.to_string()),
        })),
        ..Default::default()
    };
    let granted = HistoryEvent {
        event_type: Some(Event::EventRaised(EventRaisedEvent {
            name: SECTION.into(),
            input: None,
        })),
        ..Default::default()
    };
    let lockset = json!([{"name":"E","key":"a"}, "@e@b", "@e@c", "@e@d"]);
    let past = [
        sent("@e@a", "op", json!({"id":SECTION,"lockset":lockset})),
        granted,
        sent("@e@a", "op", json!({"id":CALL,"op":"get"})),
    ];
    let new = [
        // The section of another lock, then each accepted form of a release.
        sent("@e@a", "release", json!({"id":CALL})),
        sent("@e@b", "release", json!({"id":SECTION})),
        sent("@e@c", "release", Value::Null),
        release(SECTION, "@e@d"),
        // Ordinary events to an entity-shaped ID, and a marker without a lock set.
        sent("@e@y", "notice", json!({"id":"order-7"})),
        sent("@e@z", "notice", json!("text")),
        sent("@e@bare", "op", json!({"id":BARE})),
    ];
    let end = |locks| {
        let details = TaskFailureDetails::default();
        fail_completion(response(vec![]), details, 4096, locks).unwrap()
    };
    let output = end(HeldLocks::capture(&past, &new));
    assert_eq!(output.dropped_unlocks, 0);
    let (_, unlocks) = output.response.actions.split_last().unwrap();
    assert_eq!(
        unlocks,
        [unlock(-1, SECTION, "@e@a"), unlock(-1, BARE, "@e@bare")]
    );

    let unnamed = [sent(
        "@e@a",
        "op",
        json!({"id":SECTION,"lockset":["@e@a", 7]}),
    )];
    let output = end(HeldLocks::capture(&unnamed, &[]));
    assert_eq!(output.dropped_unlocks, 1);
    assert_eq!(output.response.actions.len(), 2);
}
