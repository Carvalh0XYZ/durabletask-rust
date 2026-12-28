//! Worker-side history delivery and orchestration completion budgets.
//!
//! Assemble the request and load its external payloads before replay. Then capture
//! outstanding locks, before replay consumes the events. Apply the completion bound after setting delivery metadata and externalizing
//! payloads. The caller remains responsible for acknowledging or abandoning the work item.

use crate::{
    Client, EntityId,
    resilience::WorkerPolicy,
    wire::{
        CompleteOrchestrationAction, EntityUnlockSentEvent, EventSentEvent, HistoryChunk,
        HistoryEvent, OrchestrationStatus, OrchestratorAction, OrchestratorRequest,
        OrchestratorResponse, SendEntityMessageAction, StreamInstanceHistoryRequest,
        TaskFailureDetails, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Entity,
    },
};
use prost::Message;
use serde_json::Value;
use std::{collections::HashMap, error::Error, fmt, sync::Arc};
use tonic::{Code, Status};
use uuid::Uuid;

const MAX_COMPLETION: usize = 4_089_446;

/// Failure to prepare a complete orchestration request. No partial history is exposed.
#[derive(Debug)]
#[non_exhaustive]
pub enum StreamError {
    /// Invalid per-worker configuration.
    InvalidLimit,
    /// A chunk would exceed the configured number of events.
    Events(usize),
    /// A chunk would exceed the configured aggregate wire size.
    Bytes(usize),
    /// The allocator could not retain another chunk.
    Allocation(std::collections::TryReserveError),
    /// The stream failed to open or make progress within the silence budget.
    Silent,
    /// Preparing the authenticated request failed.
    Request(anyhow::Error),
    /// The service or transport returned a non-OK status.
    Rpc(Box<Status>),
}

impl StreamError {
    /// Distinguish local policy limits from a server-side resource error.
    pub fn is_history_limit(&self) -> bool {
        matches!(self, Self::Events(_) | Self::Bytes(_))
    }

    /// Return the gRPC code for the worker's retry or abandonment policy.
    pub fn code(&self) -> Code {
        match self {
            Self::InvalidLimit => Code::InvalidArgument,
            Self::Events(_) | Self::Bytes(_) | Self::Allocation(_) => Code::ResourceExhausted,
            Self::Silent => Code::DeadlineExceeded,
            Self::Request(_) => Code::Unknown,
            Self::Rpc(status) => status.code(),
        }
    }
}

impl From<Status> for StreamError {
    fn from(status: Status) -> Self {
        Self::Rpc(Box::new(status))
    }
}

impl From<anyhow::Error> for StreamError {
    fn from(error: anyhow::Error) -> Self {
        Self::Request(error)
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimit => f.write_str("invalid worker history or completion limit"),
            Self::Events(limit) => write!(f, "streamed history exceeds {limit} events"),
            Self::Bytes(limit) => write!(f, "streamed history exceeds {limit} bytes"),
            Self::Allocation(_) => f.write_str("cannot retain streamed history"),
            Self::Silent => f.write_str("history stream exceeded the silence timeout"),
            Self::Request(_) => f.write_str("cannot prepare history request"),
            Self::Rpc(status) => write!(f, "history stream failed ({:?})", status.code()),
        }
    }
}

impl Error for StreamError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Allocation(error) => Some(error),
            Self::Request(error) => Some(error.as_ref()),
            Self::Rpc(status) => Some(status.as_ref()),
            _ => None,
        }
    }
}

/// Read one pinned wire chunk at a time. Only successful final status permits EOF.
pub trait HistoryStream: Send {
    /// Return the next chunk, or None after an OK end of stream.
    ///
    /// # Errors
    /// Propagate opening, receive and final status errors without treating them as EOF.
    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<HistoryChunk>, Status>> + Send;
}

impl HistoryStream for tonic::Streaming<HistoryChunk> {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
        self.message().await
    }
}

/// Per-delivery limits from the pinned Go worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerLimits {
    events: usize,
    bytes: usize,
    completion: usize,
}

impl Default for WorkerLimits {
    fn default() -> Self {
        Self {
            events: 100_000,
            bytes: 64 * 1024 * 1024,
            completion: MAX_COMPLETION,
        }
    }
}

impl WorkerLimits {
    /// Maximum streamed past events.
    pub fn max_events(self) -> usize {
        self.events
    }

    /// Aggregate encoded HistoryChunk budget, including repeated field framing.
    pub fn max_bytes(self) -> usize {
        self.bytes
    }

    /// Maximum encoded orchestrator response, including its token.
    pub fn completion_bytes(self) -> usize {
        self.completion
    }

    /// Set the maximum number of events retained per streamed history.
    ///
    /// # Errors
    /// Accepts 1 through 1,000,000 events.
    pub fn with_max_events(self, events: usize) -> Result<Self, StreamError> {
        if !(1..=1_000_000).contains(&events) {
            return Err(StreamError::InvalidLimit);
        }
        Ok(Self { events, ..self })
    }

    /// Set the aggregate wire budget.
    ///
    /// # Errors
    /// Accepts 1 byte through 1 GiB.
    pub fn with_max_bytes(self, bytes: usize) -> Result<Self, StreamError> {
        if !(1..=1_073_741_824).contains(&bytes) {
            return Err(StreamError::InvalidLimit);
        }
        Ok(Self { bytes, ..self })
    }

    /// Lower the completion budget. The smallest configured value wins.
    ///
    /// # Errors
    /// Accepts 64 KiB through 4,089,446 bytes.
    pub fn with_completion_bytes(self, bytes: usize) -> Result<Self, StreamError> {
        if !(65_536..=MAX_COMPLETION).contains(&bytes) {
            return Err(StreamError::InvalidLimit);
        }
        Ok(Self {
            completion: self.completion.min(bytes),
            ..self
        })
    }

    /// Open a worker history stream only when required and publish the request only at OK EOF.
    /// An error or cancellation drops all retained events and the stream for this delivery.
    ///
    /// # Errors
    /// Returns a local limit, allocation, silence, request or gRPC error before dispatch.
    pub async fn assemble<S, F>(
        self,
        mut request: OrchestratorRequest,
        policy: WorkerPolicy,
        open: impl FnOnce(StreamInstanceHistoryRequest) -> F,
    ) -> Result<OrchestratorRequest, StreamError>
    where
        S: HistoryStream,
        F: Future<Output = Result<S, StreamError>>,
    {
        if !request.requires_history_streaming {
            return Ok(request);
        }
        let body = StreamInstanceHistoryRequest {
            instance_id: request.instance_id.clone(),
            execution_id: request.execution_id.clone(),
            for_work_item_processing: true,
        };
        // A required stream replaces any inline past, including on empty successful EOF.
        request.past_events = Vec::new();
        let mut stream = receive(policy, open(body)).await??;
        let mut bytes_left = self.bytes;
        let mut until_yield = 256;
        while let Some(chunk) = receive(policy, stream.next_chunk()).await?? {
            if chunk.events.len() > self.events - request.past_events.len() {
                return Err(StreamError::Events(self.events));
            }
            bytes_left = bytes_left
                .checked_sub(chunk.encoded_len())
                .ok_or(StreamError::Bytes(self.bytes))?;
            request
                .past_events
                .try_reserve(chunk.events.len())
                .map_err(StreamError::Allocation)?;
            request.past_events.extend(chunk.events);
            until_yield -= 1;
            if until_yield == 0 {
                tokio::task::yield_now().await;
                until_yield = 256;
            }
        }
        request.requires_history_streaming = false;
        Ok(request)
    }

    /// Apply the final post-externalization completion budget.
    ///
    /// # Errors
    /// Returns an error when even the failure envelope cannot fit.
    pub fn complete(
        self,
        response: OrchestratorResponse,
        locks: HeldLocks,
    ) -> Result<Completion, CompletionError> {
        bound_completion(response, self.completion, locks)
    }
}

async fn receive<T>(policy: WorkerPolicy, next: impl Future<Output = T>) -> Result<T, StreamError> {
    match policy.idle_timeout() {
        Some(timeout) => tokio::time::timeout(timeout, next)
            .await
            .map_err(|_| StreamError::Silent),
        None => Ok(next.await),
    }
}

impl Client {
    /// Restore the past of a streamed work item using the authenticated worker connection.
    /// Inline work items bypass the RPC.
    ///
    /// # Errors
    /// Propagates authentication, stream, timeout and local budget errors.
    pub async fn prepare_orchestrator_request(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest, StreamError> {
        limits
            .assemble(request, policy, |body| async move {
                let req = self.request(body).await?;
                Ok(self.rpc.stream_instance_history(req).await?.into_inner())
            })
            .await
    }
}

/// Locks still outstanding when replay starts. Only entity IDs and critical sections are retained.
///
/// One entity can have several entries. A section that waits for a call gives the entity
/// back late, and the next section can request it before that. A legacy marker without a
/// lock set can also be a call, and no reply proves which one it is. Each entry therefore
/// ends only with its own release. An entity ignores an unlock from a section that does
/// not hold it, but a missing unlock leaves it locked.
#[derive(Default)]
pub struct HeldLocks {
    // The sections of each entity, with their request order.
    held: HashMap<String, Vec<(usize, Arc<str>)>>,
    order: usize,
    // Members of a legacy lock set that name no entity, and lock requests that
    // could not be loaded. They cannot be released.
    unreadable: usize,
}

/// The section and members of a lock request that history keeps as an ordinary
/// entity message. A call or signal carries an operation. A marker without a
/// lock set names only its target, so a call recorded that way also counts.
fn legacy_lock(sent: &EventSentEvent) -> Option<(Arc<str>, Vec<Option<String>>)> {
    let body: Value = serde_json::from_str(sent.input.as_deref()?).ok()?;
    let section = body.get("id")?.as_str()?;
    Uuid::parse_str(section).ok()?;
    if body.get("op").is_some_and(|op| !op.is_null()) {
        return None;
    }
    let members = match body.get("lockset").and_then(Value::as_array) {
        Some(members) => members.iter().map(member).collect(),
        None => vec![Some(sent.instance_id.clone())],
    };
    Some((section.into(), members))
}

fn member(entity: &Value) -> Option<String> {
    if let Some(id) = entity.as_str() {
        return id.starts_with('@').then(|| id.to_owned());
    }
    let part = |key| entity.get(key).and_then(Value::as_str);
    let id = EntityId::new(part("name")?, part("key")?).ok()?;
    Some(id.to_string())
}

impl HeldLocks {
    /// Follow service order across the past/new boundary. Pending acquisitions also need release.
    /// Load external payloads first: a lock request behind a reference is invisible here.
    pub fn capture(past: &[HistoryEvent], new: &[HistoryEvent]) -> Self {
        let mut locks = Self::default();
        for event in past.iter().chain(new) {
            match &event.event_type {
                Some(Event::EntityLockRequested(requested)) => {
                    let section: Arc<str> = Arc::from(requested.critical_section_id.as_str());
                    for entity in &requested.lock_set {
                        locks.acquire(entity, &section);
                    }
                }
                Some(Event::EntityUnlockSent(unlock)) => {
                    if let Some(entity) = &unlock.target_instance_id {
                        locks.release(entity, &unlock.critical_section_id);
                    }
                }
                Some(Event::EventSent(sent)) if sent.instance_id.starts_with('@') => {
                    if sent.name == "release" {
                        locks.legacy_release(sent);
                    } else if let Some((section, members)) = legacy_lock(sent) {
                        for member in members {
                            match member {
                                Some(entity) => locks.acquire(&entity, &section),
                                None => locks.unreadable += 1,
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        locks
    }

    /// Count lock requests whose payload is lost.
    pub(crate) fn with_unloaded(mut self, requests: usize) -> Self {
        self.unreadable += requests;
        self
    }

    fn acquire(&mut self, entity: &str, section: &Arc<str>) {
        let held = self.held.entry(entity.to_owned()).or_default();
        if held.iter().all(|(_, known)| known != section) {
            held.push((self.order, Arc::clone(section)));
            self.order += 1;
        }
    }

    /// Forget one section's lock. Another section's release changes nothing.
    fn release(&mut self, entity: &str, section: &str) {
        if let Some(held) = self.held.get_mut(entity) {
            held.retain(|(_, known)| **known != *section);
        }
    }

    /// A legacy release can omit its section. It then ends a lock only if there is
    /// no doubt which one.
    fn legacy_release(&mut self, sent: &EventSentEvent) {
        let body = match sent.input.as_deref().map(serde_json::from_str::<Value>) {
            None => Value::Null,
            Some(Ok(body)) => body,
            Some(Err(_)) => return,
        };
        if let Some(section) = body.get("id").and_then(Value::as_str) {
            self.release(&sent.instance_id, section);
        } else if let Some(held) = self.held.get_mut(&sent.instance_id)
            && held.len() == 1
        {
            held.clear();
        }
    }
}

/// A bounded response with the count of unlocks omitted for size. Send it only
/// through [`Completion::releasing_locks`].
#[must_use]
pub struct Completion {
    /// The original response or a bounded terminal failure.
    pub response: OrchestratorResponse,
    /// Outstanding unlocks that would not fit before the failure, or whose
    /// entity a legacy lock request does not name or whose payload is lost.
    pub dropped_unlocks: usize,
}

impl Completion {
    /// The response, if it releases every entity lock of the instance.
    ///
    /// A failure without a release ends the workflow, and nothing can unlock the
    /// entity after that. Give the work item back instead, after a pause.
    ///
    /// # Errors
    /// Returns [`UnreleasedLocks`] if the response omits an unlock.
    pub fn releasing_locks(self) -> Result<OrchestratorResponse, UnreleasedLocks> {
        match self.dropped_unlocks {
            0 => Ok(self.response),
            count => Err(UnreleasedLocks(count)),
        }
    }
}

/// A completion that would leave this number of entity locks behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnreleasedLocks(pub usize);

impl fmt::Display for UnreleasedLocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the completion cannot release {} entity locks; reduce its payload or the size of the critical section",
            self.0
        )
    }
}

impl Error for UnreleasedLocks {}

impl fmt::Debug for Completion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Completion")
            .field("bytes", &self.response.encoded_len())
            .field("dropped_unlocks", &self.dropped_unlocks)
            .finish()
    }
}

/// Even a replacement failure without unlocks exceeds the configured budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletionError {
    /// Minimum bytes needed to preserve delivery identity and the terminal failure.
    pub required: usize,
    /// Maximum bytes the worker may send.
    pub limit: usize,
}

impl fmt::Display for CompletionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "orchestration failure requires {} bytes, limit is {}",
            self.required, self.limit
        )
    }
}

impl Error for CompletionError {}

/// Keep a fitting response intact or replace an oversized decision with a permanent failure.
/// Use WorkerLimits::complete for the worker policy or supply a tighter transport budget here.
///
/// # Errors
/// Refuses to return an oversized fallback when the mandatory envelope alone cannot fit.
pub fn bound_completion(
    response: OrchestratorResponse,
    limit: usize,
    locks: HeldLocks,
) -> Result<Completion, CompletionError> {
    let size = response.encoded_len();
    if size <= limit {
        return Ok(Completion {
            response,
            dropped_unlocks: 0,
        });
    }
    let mib = |bytes: usize| bytes as f64 / (1024.0 * 1024.0);
    let oversized = response.actions.iter().find_map(|action| {
        let bytes = action.encoded_len();
        (bytes > limit).then_some((action.id, bytes))
    });
    let message = match oversized {
        Some((id, bytes)) => format!(
            "orchestrator action {id} exceeds the {:.2} MiB worker completion bound: {:.2} MiB; \
             configure large-payload externalization for oversized action payloads",
            mib(limit),
            mib(bytes),
        ),
        None => format!(
            "orchestrator response with {} actions exceeds the {:.2} MiB worker completion bound: \
             {:.2} MiB; reduce per-turn fan-out or configure large-payload externalization for action payloads",
            response.actions.len(),
            mib(limit),
            mib(size),
        ),
    };
    let details = TaskFailureDetails {
        error_type: "OrchestratorResponseTooLarge".into(),
        error_message: message,
        is_non_retriable: true,
        ..Default::default()
    };
    fail_completion(response, details, limit, locks)
}

fn explicit_unlock(action: &OrchestratorAction) -> Option<&EntityUnlockSentEvent> {
    let Some(Action::SendEntityMessage(message)) = &action.orchestrator_action_type else {
        return None;
    };
    match &message.entity_message_type {
        Some(Entity::EntityUnlockSent(unlock)) => Some(unlock),
        _ => None,
    }
}

fn release(owner: &str, section: &str, target: String) -> OrchestratorAction {
    let unlock = EntityUnlockSentEvent {
        critical_section_id: section.to_owned(),
        parent_instance_id: Some(owner.to_owned()),
        target_instance_id: Some(target),
    };
    OrchestratorAction {
        id: -1,
        orchestrator_action_type: Some(Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type: Some(Entity::EntityUnlockSent(unlock)),
        })),
    }
}

/// Replace an unsendable decision with a terminal failure and the longest fitting unlock prefix.
/// Existing unlocks precede history-derived unlocks. A rejected rewind discards old lock history.
///
/// # Errors
/// Returns the required wire length if the identity, trace and failure cannot fit.
pub fn fail_completion(
    response: OrchestratorResponse,
    details: TaskFailureDetails,
    limit: usize,
    mut locks: HeldLocks,
) -> Result<Completion, CompletionError> {
    let terminal = OrchestratorAction {
        id: -1,
        orchestrator_action_type: Some(Action::CompleteOrchestration(
            CompleteOrchestrationAction {
                orchestration_status: OrchestrationStatus::Failed.into(),
                failure_details: Some(details),
                ..Default::default()
            },
        )),
    };
    let mut failed = OrchestratorResponse {
        instance_id: response.instance_id,
        completion_token: response.completion_token,
        orchestration_trace_context: response.orchestration_trace_context,
        completion_count: response.completion_count,
        actions: vec![terminal],
        ..Default::default()
    };
    let required = failed.encoded_len();
    let mut remaining = limit
        .checked_sub(required)
        .ok_or(CompletionError { required, limit })?;
    let mut explicit = Vec::new();
    for action in response.actions {
        if let Some(unlock) = explicit_unlock(&action) {
            if let Some(target) = &unlock.target_instance_id {
                locks.release(target, &unlock.critical_section_id);
            }
            explicit.push(action);
        } else if matches!(
            action.orchestrator_action_type,
            Some(Action::RewindOrchestration(_))
        ) {
            locks = HeldLocks::default();
        }
    }
    let mut pending = locks
        .held
        .into_iter()
        .flat_map(|(entity, held)| held.into_iter().map(move |h| (entity.clone(), h)))
        .collect::<Vec<_>>();
    pending.sort_unstable_by_key(|(_, (order, _))| *order);
    let mut dropped = explicit.len() + pending.len() + locks.unreadable;
    let generated = pending
        .into_iter()
        .map(|(entity, (_, section))| release(&failed.instance_id, &section, entity));
    for action in explicit.into_iter().chain(generated) {
        // OrchestratorResponse.actions is repeated message field 2, with a one-byte tag.
        let size = action.encoded_len();
        let Some(left) = remaining
            .checked_sub(1 + prost::length_delimiter_len(size))
            .and_then(|bytes| bytes.checked_sub(size))
        else {
            break;
        };
        remaining = left;
        failed.actions.push(action);
        dropped -= 1;
    }
    failed.actions.rotate_left(1);
    Ok(Completion {
        response: failed,
        dropped_unlocks: dropped,
    })
}
