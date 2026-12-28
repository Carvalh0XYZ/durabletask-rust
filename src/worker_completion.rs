//! One-shot settlements for admitted Go-compatible worker deliveries.
//! Configure the subscription with PayloadCodec::configure_worker. Resolve streamed
//! history and check registration before passing a turn to the executor.
use crate::{
    Context, Workflow,
    payload::{
        AsyncPayloadStore, FileStore, PayloadCodec, PayloadError, PayloadPolicy, PayloadStore,
    },
    streamed_history::{Completion, HeldLocks, UnreleasedLocks, WorkerLimits, fail_completion},
    wire::{history_event::EventType as Event, *},
    worker_filters::{REDELIVERY, Settlement as Rpc, WorkerIo, lease_expired},
    worker_options::WorkerSubscription,
};
use anyhow::{Context as _, Result, ensure};
use prost::Message;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    error::Error,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tonic::Code;

/// The original ownership token and its matching abandon method.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lease {
    Activity(String),
    Orchestration(String),
    Entity(String),
}
/// An owned RPC decision. Abandonment keeps the local cause for diagnostics.
#[must_use]
pub enum Delivery {
    Activity(ActivityResponse),
    Orchestration(Completion),
    Entity(EntityBatchResult),
    Abandon(Lease, anyhow::Error),
}
/// The final outcome once the scheduler has replied.
#[derive(Debug)]
pub enum Settlement {
    Completed,
    Lost,
    Abandoned(anyhow::Error),
}
impl Lease {
    /// Release rejected completions once. An expired lease is already lost.
    #[must_use]
    pub fn fallback(self, code: Code) -> Option<Self> {
        (!matches!(code, Code::Ok | Code::NotFound)).then_some(self)
    }
    pub(crate) fn release(self) -> Rpc {
        use work_item::Request;
        let (completion_token, request) = match self {
            Self::Activity(token) => (token, Request::ActivityRequest(Default::default())),
            Self::Orchestration(token) => (token, Request::OrchestratorRequest(Default::default())),
            Self::Entity(token) => (token, Request::EntityRequestV2(Default::default())),
        };
        Rpc::Abandon(WorkItem {
            completion_token,
            request: Some(request),
        })
    }
}
impl Delivery {
    // All transports must abandon rather than submit a failure that strands a lock.
    pub(crate) async fn guard_locks(self, mut wait: impl AsyncFnMut(std::time::Duration)) -> Self {
        let delivery = match self {
            Self::Orchestration(c) if c.dropped_unlocks != 0 => Self::Abandon(
                Lease::Orchestration(c.response.completion_token),
                UnreleasedLocks(c.dropped_unlocks).into(),
            ),
            other => other,
        };
        if let Self::Abandon(_, error) = &delivery
            && let Some(lost) = error.downcast_ref::<UnreleasedLocks>()
        {
            eprintln!("{lost}");
            wait(REDELIVERY).await;
        }
        delivery
    }

    /// Return the route for a possible release after the completion RPC.
    #[must_use]
    pub fn completion_lease(&self) -> Option<Lease> {
        match self {
            Self::Activity(r) => Some(Lease::Activity(r.completion_token.clone())),
            Self::Orchestration(c) => {
                Some(Lease::Orchestration(c.response.completion_token.clone()))
            }
            Self::Entity(r) => Some(Lease::Entity(r.completion_token.clone())),
            Self::Abandon(..) => None,
        }
    }
    /// Apply the owning subscription's timeout and backoff to both settlement paths.
    /// Keep this future alive through the last acknowledgement, even during intake shutdown.
    ///
    /// # Errors
    /// Returns the last error if abandonment cannot be confirmed.
    pub async fn send(
        self,
        io: &mut impl WorkerIo,
        subscription: &WorkerSubscription,
    ) -> Result<Settlement> {
        // Both callbacks borrow the same generation. They run sequentially.
        let io = tokio::sync::Mutex::new(io);
        self.send_with(
            subscription,
            async |rpc| io.lock().await.settle(rpc).await,
            async |delay| io.lock().await.wait(delay).await,
        )
        .await
    }

    /// Use a custom transport and delay source for the same worker generation.
    /// Retry the frozen response, never the executor.
    ///
    /// # Errors
    /// Preserves the final status if ownership could not be settled.
    pub async fn send_with(
        self,
        subscription: &WorkerSubscription,
        mut send: impl AsyncFnMut(Rpc) -> Result<()>,
        mut wait: impl AsyncFnMut(std::time::Duration),
    ) -> Result<Settlement> {
        let delivery = self.guard_locks(&mut wait).await;
        let lease = delivery.completion_lease();
        let (lease, cause) = match delivery {
            Self::Abandon(lease, cause) => (lease, cause),
            completion => {
                let rpc = match completion {
                    Self::Activity(r) => Rpc::Activity(r),
                    Self::Orchestration(c) => Rpc::Orchestration(c.response),
                    Self::Entity(r) => Rpc::Entity(r),
                    Self::Abandon(..) => unreachable!(),
                };
                let error = match subscription
                    .retry_settlement(
                        "complete worker task",
                        async || send(rpc.clone()).await,
                        &mut wait,
                    )
                    .await
                {
                    Ok(()) => return Ok(Settlement::Completed),
                    Err(e) => e,
                };
                let code = error
                    .downcast_ref::<tonic::Status>()
                    .map_or(Code::Unknown, tonic::Status::code);
                let Some(lease) = lease.context("missing completion lease")?.fallback(code) else {
                    return Ok(Settlement::Lost);
                };
                (lease, error)
            }
        };
        let rpc = lease.release();
        match subscription
            .retry_settlement(
                "abandon worker task",
                async || send(rpc.clone()).await,
                wait,
            )
            .await
        {
            Ok(()) => Ok(Settlement::Abandoned(cause)),
            Err(e) if lease_expired(&e) => Ok(Settlement::Lost),
            Err(e) => Err(e.context("worker abandonment unconfirmed")),
        }
    }
}
/// Public failures of an executor that panicked, by kind of work. The panic
/// text can hold application data. Only the host's panic hook receives it.
pub(crate) const PANICKED: [&str; 3] = [
    "activity executor panicked",
    "orchestration executor panicked",
    "entity executor panicked",
];
/// Keep a fitting activity response, or replace it with a permanent failure.
/// The activity ran, so a response that the scheduler refuses must not repeat it.
pub(crate) fn bounded_activity(
    mut reply: ActivityResponse,
    maximum: usize,
) -> Result<ActivityResponse> {
    let size = reply.encoded_len();
    if size > maximum {
        reply.result = None;
        reply.failure_details = Some(TaskFailureDetails {
            is_non_retriable: true,
            ..failure(
                "ActivityResponseTooLarge",
                &format!(
                    "activity response of {size} bytes exceeds the {maximum} byte worker completion bound. Configure large-payload externalization or reduce the payload size"
                ),
            )
        });
        ensure!(
            reply.encoded_len() <= maximum,
            "activity failure exceeds completion limit"
        );
    }
    Ok(reply)
}
/// Fail a panicked turn, but only when every lock it holds is released with it.
pub(crate) fn panicked_turn(
    reply: OrchestratorResponse,
    limits: WorkerLimits,
    locks: HeldLocks,
) -> Result<Completion> {
    let details = failure("OrchestratorPanic", PANICKED[1]);
    failed_turn(reply, details, limits, locks)
}
/// End an instance as failed, but only when every lock it holds is released with it.
pub(crate) fn failed_turn(
    reply: OrchestratorResponse,
    details: TaskFailureDetails,
    limits: WorkerLimits,
    locks: HeldLocks,
) -> Result<Completion> {
    let failed = fail_completion(reply, details, limits.completion_bytes(), locks)?;
    ensure!(
        failed.dropped_unlocks == 0,
        UnreleasedLocks(failed.dropped_unlocks)
    );
    Ok(failed)
}
pub(crate) fn failure(kind: &str, message: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: kind.into(),
        error_message: message[..message.floor_char_boundary(1024)].into(),
        ..Default::default()
    }
}

/// Convert a present V2 request and reject empty operation envelopes before dispatch.
///
/// # Errors
/// Missing or malformed inputs, IDs and return routes fail admission.
pub fn v2_batch(
    request: Option<EntityRequest>,
) -> Result<(EntityBatchRequest, Vec<OperationInfo>)> {
    let request = request.context("entity request must not be nil")?;
    ensure!(
        request
            .operation_requests
            .iter()
            .all(|e| e.event_type.is_some()),
        "entity operation history event must not be nil"
    );
    request.into_batch()
}
fn validate(r: &EntityBatchResult, count: usize) -> Result<()> {
    ensure!(!r.requires_state, "V2 entity results cannot request state");
    if r.failure_details.is_some() {
        ensure!(
            r.entity_state.is_none()
                && r.actions.is_empty()
                && r.results.is_empty()
                && r.operation_infos.is_empty(),
            "entity batch failures must not contain partial effects"
        );
    } else {
        ensure!(
            r.operation_infos.is_empty(),
            "entity executor result must not set operation routing metadata"
        );
        ensure!(
            r.results.len() == count,
            "V2 entity result count {} does not match operation count {count}",
            r.results.len()
        );
        ensure!(
            r.results.iter().all(|op| op.result_type.is_some()),
            "missing operation outcome"
        );
    }
    ensure!(
        r.completion_count == 0,
        "executor supplied a completion count"
    );
    Ok(())
}
/// Execute an admitted V2 batch. Use EntityRegistry::execute for registry dispatch.
/// Only the worker attaches routing metadata and the lease.
pub async fn entity<S: AsyncPayloadStore>(
    codec: &PayloadCodec<'_, S>,
    request: Option<EntityRequest>,
    token: String,
    maximum: usize,
    execute: impl FnOnce(EntityBatchRequest) -> Result<Option<EntityBatchResult>>,
) -> Delivery {
    let (batch, routes) = match v2_batch(request) {
        Ok(v) => v,
        Err(e) => return Delivery::Abandon(Lease::Entity(token), e),
    };
    let executed = &AtomicBool::new(false);
    let outcome = codec
        .entity_response(
            batch,
            routes,
            token.clone(),
            maximum,
            async |batch, routes| {
                executed.store(true, Ordering::Relaxed);
                let result = catch_unwind(AssertUnwindSafe(|| execute(batch)))
                    .map_err(|_| anyhow::anyhow!(PANICKED[2]))
                    .and_then(|r| r)
                    .and_then(|r| r.context("entity executor returned no result"))
                    .and_then(|r| {
                        validate(&r, routes.len())?;
                        Ok(r)
                    });
                let response = match result {
                    Ok(r) => r,
                    Err(e)
                        if matches!(
                            e.downcast_ref::<PayloadError>(),
                            Some(PayloadError::Cancelled(_))
                        ) =>
                    {
                        return Err(e);
                    }
                    Err(e) => EntityBatchResult {
                        failure_details: Some(failure("EntityBatchFailure", &e.to_string())),
                        ..Default::default()
                    },
                };
                Ok(response)
            },
        )
        .await;
    match outcome {
        Ok(mut r) => {
            if let Some(f) = &mut r.failure_details
                && f.error_type == "PayloadError"
            {
                let stage = if executed.load(Ordering::Relaxed) {
                    "externalize failed"
                } else {
                    "hydrate failed"
                };
                let message = format!("{stage}: {}", f.error_message);
                let original = std::mem::replace(&mut f.error_message, message);
                if r.encoded_len() > maximum
                    && let Some(f) = &mut r.failure_details
                {
                    f.error_message = original;
                }
            }
            Delivery::Entity(r)
        }
        Err(e) => Delivery::Abandon(Lease::Entity(token), e),
    }
}

/// A store's explicitly public, static explanation of a permanent rejection.
/// Raw storage errors can contain credentials and stay private.
#[derive(Debug)]
pub struct PublicStoreFailure(&'static str);
impl PublicStoreFailure {
    /// Supply only a diagnostic safe for orchestration history and clients.
    #[must_use]
    pub fn permanent(public_reason: &'static str) -> PayloadError {
        PayloadError::PermanentStore(Arc::new(Self(public_reason)))
    }
}
impl std::fmt::Display for PublicStoreFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl Error for PublicStoreFailure {}

/// A rewind owns no lock of the previous generation.
pub(crate) fn is_rewind(request: &OrchestratorRequest) -> bool {
    request
        .new_events
        .iter()
        .any(|e| matches!(e.event_type, Some(Event::ExecutionRewound(_))))
        && request
            .past_events
            .iter()
            .any(|e| matches!(e.event_type, Some(Event::ExecutionCompleted(_))))
}

/// The locks to release if this turn fails. Load external payloads first.
pub(crate) fn held_locks(request: &OrchestratorRequest) -> HeldLocks {
    if is_rewind(request) {
        HeldLocks::default()
    } else {
        HeldLocks::capture(&request.past_events, &request.new_events)
    }
}

/// Execute a hydrated turn with an application-selected replay engine, including Turn::replay.
/// Pass a complete history. The executor sees entity parameters and owns the partial count.
pub async fn orchestration<S: AsyncPayloadStore>(
    codec: &PayloadCodec<'_, S>,
    mut request: OrchestratorRequest,
    token: String,
    limits: WorkerLimits,
    execute: impl FnOnce(OrchestratorRequest) -> Result<OrchestratorResponse>,
) -> Delivery {
    let prepared: Result<Completion> = async {
        ensure!(
            !request.requires_history_streaming,
            "incomplete orchestration history"
        );
        let mut reply = OrchestratorResponse {
            instance_id: request.instance_id.clone(),
            completion_token: token.clone(),
            orchestration_trace_context: request.orchestration_trace_context.clone(),
            ..Default::default()
        };
        let (fault, locks) = match codec.hydrate_until_error(&mut request).await {
            Err((failed, e)) if e.is_permanent() => {
                (e, codec.unread_locks(&mut request, failed).await?)
            }
            Err((_, e)) => return Err(e.into()),
            Ok(()) => {
                // A lock request can be behind a reference until now.
                let locks = held_locks(&request);
                let mut response = match catch_unwind(AssertUnwindSafe(|| execute(request))) {
                    Ok(Ok(response)) => response,
                    // The payload store can hide a lock from the outer worker.
                    Ok(Err(error)) if error.is::<crate::DeterministicMismatch>() => {
                        let details = crate::replay::failure(error);
                        return failed_turn(reply, details, limits, locks);
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_) => return panicked_turn(reply, limits, locks),
                };
                response.instance_id = reply.instance_id;
                response.completion_token = reply.completion_token;
                response.orchestration_trace_context = response
                    .orchestration_trace_context
                    .or(reply.orchestration_trace_context);
                reply = response;
                let id = reply.instance_id.clone();
                match codec.externalize_async(&mut reply, Some(&id)).await {
                    Ok(()) => return Ok(limits.complete(reply, locks)?),
                    Err(e) => (e, locks),
                }
            }
        };
        let reason = match &fault {
            PayloadError::TooLarge { size, maximum } => {
                format!("large payload of {size} bytes exceeds {maximum} bytes")
            }
            PayloadError::Integrity => "large payload size or SHA-256 mismatch".into(),
            PayloadError::PermanentStore(source) => source
                .downcast_ref::<PublicStoreFailure>()
                .map_or_else(|| fault.to_string(), ToString::to_string),
            _ => fault.to_string(),
        };
        let details = fault.failure_details(&reason).ok_or(fault)?;
        Ok(fail_completion(
            reply,
            details,
            limits.completion_bytes(),
            locks,
        )?)
    }
    .await;
    match prepared {
        Ok(c) => Delivery::Orchestration(c),
        Err(e) => Delivery::Abandon(Lease::Orchestration(token), e),
    }
}

// Keep the original error available for Go property projection while letting the SDK
// enforce registration, hydration, payload sizing and response identity.
enum ActivityFault {
    Application(anyhow::Error),
    Panic(TaskFailureDetails),
}
struct Project<'a, W> {
    workflow: &'a W,
    error: OnceLock<ActivityFault>,
}
impl<W: Workflow> Workflow for Project<'_, W> {
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        self.workflow.run(ctx, input)
    }
    fn activity(&self, id: &str, task: i32, name: &str, input: Value) -> Result<Value> {
        match catch_unwind(AssertUnwindSafe(|| {
            self.workflow.activity(id, task, name, input)
        })) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(e)) => {
                let _ = self.error.set(ActivityFault::Application(e));
                anyhow::bail!("activity failed")
            }
            Err(_) => {
                let _ = self.error.set(ActivityFault::Panic(failure(
                    "TaskActivityPanic",
                    PANICKED[0],
                )));
                anyhow::bail!("activity panicked")
            }
        }
    }
}
/// Execute a registered activity and enrich application errors with bounded properties.
pub async fn activity_with_provider<S: AsyncPayloadStore, W: Workflow>(
    codec: &PayloadCodec<'_, S>,
    workflow: &W,
    request: ActivityRequest,
    token: String,
    limits: WorkerLimits,
    provider: impl FnMut(&(dyn Error + 'static)) -> BTreeMap<String, Value>,
) -> Delivery {
    let project = Project {
        workflow,
        error: OnceLock::new(),
    };
    let mut r = match codec
        .activity_response(&project, request, token.clone(), limits)
        .await
    {
        Ok(r) => r,
        Err(e) => return Delivery::Abandon(Lease::Activity(token), e),
    };
    if let Some(e) = project.error.into_inner() {
        let f = match e {
            ActivityFault::Panic(details) => details,
            ActivityFault::Application(e) => catch_unwind(AssertUnwindSafe(|| {
                crate::failure_properties::from_error(&e, provider)
            }))
            .unwrap_or_else(|_| failure("TaskActivityPanic", PANICKED[0])),
        };
        let previous = r.failure_details.replace(f);
        if r.encoded_len() > limits.completion_bytes() {
            r.failure_details = previous;
        }
    }
    Delivery::Activity(r)
}
/// Execute a registered activity without custom exception properties.
pub async fn activity<S: AsyncPayloadStore, W: Workflow>(
    codec: &PayloadCodec<'_, S>,
    workflow: &W,
    request: ActivityRequest,
    token: String,
    limits: WorkerLimits,
) -> Delivery {
    activity_with_provider(codec, workflow, request, token, limits, |_| BTreeMap::new()).await
}

/// Async adapter for the SDK file store. Use one cancellation scope per delivery.
pub struct FilePayloads {
    store: Arc<FileStore>,
    cancelled: Arc<AtomicBool>,
}
impl FilePayloads {
    #[must_use]
    pub fn new(store: FileStore) -> Self {
        Self {
            store: Arc::new(store),
            cancelled: Arc::default(),
        }
    }
    /// Stop future uploads and interrupt reads between blocks. Published files remain valid.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release)
    }
}
impl PayloadPolicy for FilePayloads {}
impl AsyncPayloadStore for FilePayloads {
    async fn upload_async(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> Result<String, PayloadError> {
        let store = self.store.clone();
        let cancelled = self.cancelled.clone();
        let data = data.to_vec();
        let instance = instance.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            if cancelled.load(Ordering::Acquire) {
                return Err(PayloadError::Cancelled(Arc::new(std::io::Error::from(
                    std::io::ErrorKind::Interrupted,
                ))));
            }
            store.upload(&data, instance.as_deref())
        })
        .await
        .map_err(|e| PayloadError::Store(Arc::new(e)))?
    }
    async fn download_async(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        let store = self.store.clone();
        let cancelled = self.cancelled.clone();
        let location = location.to_owned();
        tokio::task::spawn_blocking(move || {
            store.download_while(&location, limit, || !cancelled.load(Ordering::Acquire))
        })
        .await
        .map_err(|e| PayloadError::Store(Arc::new(e)))?
    }
}
