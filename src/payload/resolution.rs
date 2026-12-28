//! Opt-in payload handling at client and worker boundaries.
//!
//! The codec owns no transport state. A client wrapper borrows one client and uses
//! its normal request metadata and failure tracking. Worker methods prepare one
//! response without sending or acknowledging it. Storage I/O stays outside replay.

use super::{
    AsyncPayloadStore, MemoryStore, PayloadCodec, PayloadError, PayloadFields, PayloadPolicy,
    PayloadStore,
};
use crate::{
    Client, EntityId, HistoryError, HistoryQuery, HistorySnapshot, OrchestrationQuery, Workflow,
    entity_query::EntityQuery,
    replay::{decode, failure, replay},
    rewind::terminal_rewind,
    streamed_history::{Completion, HeldLocks, HistoryStream, WorkerLimits, fail_completion},
    wire::{history_event::EventType as Event, operation_result::ResultType as Outcome, *},
    worker_completion::{held_locks, is_rewind},
};
use anyhow::{Context as _, Result, ensure};
use prost::Message;
use std::{
    collections::HashMap,
    time::{Duration, SystemTime},
};

impl AsyncPayloadStore for MemoryStore {
    async fn upload_async(
        &self,
        data: &[u8],
        instance: Option<&str>,
    ) -> Result<String, PayloadError> {
        self.upload(data, instance)
    }

    async fn download_async(&self, location: &str, limit: usize) -> Result<Vec<u8>, PayloadError> {
        self.download(location, limit)
    }
}

/// A prepared client mutation. Its payload is already serialized.
pub trait Mutation: PayloadFields {
    /// Validate the destination before any upload and return its storage scope.
    ///
    /// # Errors
    /// Reject invalid instance, operation or request identities.
    fn scope(&self) -> Result<&str>;
}

impl Mutation for CreateInstanceRequest {
    fn scope(&self) -> Result<&str> {
        ensure!(
            !self.name.is_empty()
                && !self.instance_id.is_empty()
                && self.instance_id.parse::<EntityId>().is_err(),
            "invalid workflow identity"
        );
        Ok(&self.instance_id)
    }
}

impl Mutation for RaiseEventRequest {
    fn scope(&self) -> Result<&str> {
        ensure!(
            !self.name.is_empty() && !self.instance_id.is_empty(),
            "missing event destination"
        );
        Ok(&self.instance_id)
    }
}

impl Mutation for TerminateRequest {
    fn scope(&self) -> Result<&str> {
        ensure!(
            !self.instance_id.is_empty(),
            "missing termination destination"
        );
        Ok(&self.instance_id)
    }
}

impl Mutation for SignalEntityRequest {
    fn scope(&self) -> Result<&str> {
        self.instance_id.parse::<EntityId>()?;
        ensure!(
            !self.request_id.is_empty() && !self.name.is_empty(),
            "missing operation or request ID"
        );
        Ok(&self.instance_id)
    }
}

impl<S: PayloadPolicy + ?Sized> PayloadCodec<'_, S> {
    /// Update only the large-payload capability. Call before GetWorkItems.
    pub fn configure_worker(&self, request: &mut GetWorkItemsRequest) {
        let flag = i32::from(WorkerCapability::LargePayloads);
        request.capabilities.retain(|&item| item != flag);
        if self.store.is_some() {
            request.capabilities.push(flag);
        }
    }
}

fn charge(remaining: &mut usize, event: &HistoryEvent) -> Result<()> {
    *remaining = remaining
        .checked_sub(event.encoded_len())
        .ok_or(HistoryError::LimitExceeded)?;
    Ok(())
}

impl<S: PayloadStore + ?Sized> PayloadCodec<'_, S> {
    /// Collect a synchronous client history and resolve it after identity validation.
    ///
    /// # Errors
    /// Returns query, transport, retained-size or payload errors without a partial snapshot.
    pub fn history_with<I: IntoIterator<Item = HistoryChunk>>(
        &self,
        instance: &str,
        query: &HistoryQuery,
        open: impl FnOnce(StreamInstanceHistoryRequest) -> Result<I>,
    ) -> Result<HistorySnapshot> {
        let mut history = query.collect(open(query.request(instance)?)?)?;
        let mut remaining = query.max_bytes();
        for event in &mut history.events {
            self.hydrate(event)?;
            charge(&mut remaining, event)?;
        }
        Ok(history)
    }
}

impl<'store, S: AsyncPayloadStore> PayloadCodec<'store, S> {
    /// Bind this codec to a client. Dropping the wrapper releases the mutable borrow.
    pub fn client<'client>(self, client: &'client mut Client) -> PayloadClient<'client, 'store, S> {
        PayloadClient {
            client,
            codec: self,
        }
    }

    /// Externalize a serialized request before invoking the sender once.
    ///
    /// # Errors
    /// Failed validation or upload prevents dispatch. Propagates the original send error.
    pub async fn send_with<M: Mutation, T>(
        &self,
        mut body: M,
        send: impl AsyncFnOnce(M) -> Result<T>,
    ) -> Result<T> {
        let instance = body.scope()?.to_owned();
        self.externalize_async(&mut body, Some(&instance)).await?;
        send(body).await
    }

    /// Resolve the fields actually returned for an existing instance.
    ///
    /// # Errors
    /// Rejects a missing or unrelated state and propagates fetch and storage errors.
    pub async fn get_with(
        &self,
        id: &str,
        payloads: bool,
        send: impl AsyncFnOnce(GetInstanceRequest) -> Result<GetInstanceResponse>,
    ) -> Result<Option<OrchestrationState>> {
        let response = send(GetInstanceRequest {
            instance_id: id.to_owned(),
            get_inputs_and_outputs: payloads,
        })
        .await?;
        if !response.exists {
            return Ok(None);
        }
        let mut state = response
            .orchestration_state
            .context("missing orchestration state")?;
        ensure!(state.instance_id == id, "unexpected orchestration identity");
        self.hydrate_async(&mut state).await?;
        Ok(Some(state))
    }

    /// Apply page and tag selection before resolving references on accepted rows.
    ///
    /// # Errors
    /// Returns a query or payload error without exposing a partially hydrated page.
    pub async fn query_with(
        &self,
        query: &OrchestrationQuery,
        send: impl AsyncFnMut(QueryInstancesRequest) -> Result<QueryInstancesResponse>,
    ) -> Result<QueryInstancesResponse> {
        let mut page = query.execute(send).await?;
        self.hydrate_async(&mut page).await?;
        Ok(page)
    }

    /// Deliver events as they arrive, using the Go client's execution pinning rules.
    ///
    /// With an execution ID, hold the raw prefix until a matching start arrives.
    /// Query limits bound this prefix only. With no ID, pass through all executions.
    /// The handler can receive a prefix before a later transport or identity error.
    /// Use [Self::history_async_with] for a bounded, all-or-nothing snapshot.
    ///
    /// # Errors
    /// Stops at the first identity, buffer, stream, payload or handler error.
    pub async fn stream_history_with<T: HistoryStream>(
        &self,
        id: &str,
        query: &HistoryQuery,
        open: impl AsyncFnOnce(StreamInstanceHistoryRequest) -> Result<T>,
        mut handler: impl FnMut(HistoryEvent) -> Result<()>,
    ) -> Result<()> {
        let request = query.request(id)?;
        let pin = request.execution_id.clone();
        let mut stream = open(request).await?;
        let mut held = Vec::new();
        let mut remaining = query.max_bytes();
        let mut observed = None;
        while let Some(chunk) = stream.next_chunk().await? {
            for event in chunk.events {
                if pin.is_some() {
                    if let Some(Event::ExecutionStarted(start)) = &event.event_type {
                        crate::retained_history::observe_start(
                            start,
                            pin.as_deref(),
                            &mut observed,
                        )?;
                    }
                    if observed.is_none() {
                        if held.len() >= query.max_events() {
                            return Err(HistoryError::LimitExceeded.into());
                        }
                        charge(&mut remaining, &event)?;
                        held.try_reserve(1)?;
                        held.push(event);
                        continue;
                    }
                }
                for mut ready in std::mem::take(&mut held).into_iter().chain([event]) {
                    self.hydrate_async(&mut ready).await?;
                    handler(ready)?;
                }
            }
        }
        if pin.is_some() && observed.is_none() {
            return Err(HistoryError::ExecutionMismatch.into());
        }
        Ok(())
    }

    /// Collect an async client stream. Check final status and execution identity before storage I/O.
    ///
    /// # Errors
    /// Propagates cancellation, stream errors, execution mismatches and size or payload failures.
    pub async fn history_async_with<T: HistoryStream>(
        &self,
        id: &str,
        query: &HistoryQuery,
        open: impl AsyncFnOnce(StreamInstanceHistoryRequest) -> Result<T>,
    ) -> Result<HistorySnapshot> {
        let mut stream = open(query.request(id)?).await?;
        let mut events = Vec::new();
        let mut remaining = query.max_bytes();
        while let Some(chunk) = stream.next_chunk().await? {
            if chunk.events.len() > query.max_events() - events.len() {
                return Err(HistoryError::LimitExceeded.into());
            }
            for event in &chunk.events {
                charge(&mut remaining, event)?;
            }
            events.try_reserve(chunk.events.len())?;
            events.extend(chunk.events);
        }
        drop(stream);
        let mut snapshot = query.collect([HistoryChunk { events }])?;
        let mut remaining = query.max_bytes();
        for event in &mut snapshot.events {
            self.hydrate_async(event).await?;
            charge(&mut remaining, event)?;
        }
        Ok(snapshot)
    }
}

/// A client using one store for mutation inputs, metadata, query pages and history.
/// Construct with PayloadCodec::client. No method retries a mutation after dispatch.
pub struct PayloadClient<'client, 'store, S> {
    client: &'client mut Client,
    codec: PayloadCodec<'store, S>,
}

impl<S: AsyncPayloadStore> PayloadClient<'_, '_, S> {
    /// Submit a validated start request with raw or converter-produced input.
    ///
    /// # Errors
    /// Propagates validation, upload and scheduler errors.
    pub async fn schedule(&mut self, mut body: CreateInstanceRequest) -> Result<String> {
        let span = self.client.tracer.trace_request(&mut body);
        crate::tracing::Tracer::rpc(
            span,
            self.codec.send_with(body, async |request| {
                self.client.submit_start(request).await
            }),
        )
        .await
    }

    /// Send a serialized event to the specified instance.
    ///
    /// # Errors
    /// Propagates validation, storage, authentication and scheduler errors.
    pub async fn raise_event(&mut self, body: RaiseEventRequest) -> Result<()> {
        let span = self
            .client
            .tracer
            .start_event(&body.name, &body.instance_id);
        crate::tracing::Tracer::rpc(
            span,
            self.codec
                .send_with(body, async |body| self.client.submit_event(body).await),
        )
        .await
    }

    /// Submit a termination request with its optional output.
    ///
    /// # Errors
    /// Propagates validation, storage, authentication and scheduler errors.
    pub async fn terminate(&mut self, body: TerminateRequest) -> Result<()> {
        self.codec
            .send_with(body, async |body| {
                let request = self.client.request(body).await?;
                let result = self.client.rpc.terminate_instance(request).await;
                self.client
                    .finish("/TaskHubSidecarService/TerminateInstance", result)?;
                Ok(())
            })
            .await
    }

    /// Send a serialized signal, preserving its request ID and scheduling fields.
    ///
    /// # Errors
    /// Propagates validation, storage, authentication and scheduler errors.
    pub async fn signal_entity(&mut self, body: SignalEntityRequest) -> Result<()> {
        self.codec
            .send_with(body, async |body| {
                let request = self.client.request(body).await?;
                let result = self.client.rpc.signal_entity(request).await;
                self.client
                    .finish("/TaskHubSidecarService/SignalEntity", result)?;
                Ok(())
            })
            .await
    }

    /// Read a single instance, resolving any returned payloads.
    ///
    /// # Errors
    /// Propagates request, state validation and payload errors.
    pub async fn get(&mut self, id: &str, payloads: bool) -> Result<Option<OrchestrationState>> {
        self.codec
            .get_with(id, payloads, async |body| {
                let request = self.client.request(body).await?;
                let result = self.client.rpc.get_instance(request).await;
                self.client
                    .finish("/TaskHubSidecarService/GetInstance", result)
            })
            .await
    }

    /// Wait for completion and resolve input, output and custom status.
    ///
    /// # Errors
    /// Returns wait, identity, timeout or payload errors.
    pub async fn wait(&mut self, id: &str, timeout: Duration) -> Result<OrchestrationState> {
        let mut state = self.client.wait(id, timeout).await?;
        ensure!(state.instance_id == id, "unexpected orchestration identity");
        self.codec.hydrate_async(&mut state).await?;
        Ok(state)
    }

    /// Wait for a start and resolve the returned state.
    ///
    /// # Errors
    /// Returns wait, identity, timeout or payload errors.
    pub async fn wait_started(
        &mut self,
        id: &str,
        timeout: Duration,
    ) -> Result<OrchestrationState> {
        let mut state = self.client.wait_started(id, timeout).await?;
        ensure!(state.instance_id == id, "unexpected orchestration identity");
        self.codec.hydrate_async(&mut state).await?;
        Ok(state)
    }

    /// Fetch one filtered page with resolved orchestration data.
    ///
    /// # Errors
    /// Propagates filter, transport, paging and payload errors.
    pub async fn query_instances(
        &mut self,
        query: &OrchestrationQuery,
    ) -> Result<QueryInstancesResponse> {
        self.codec
            .query_with(query, async |body| {
                let request = self.client.request(body).await?;
                let result = self.client.rpc.query_instances(request).await;
                self.client
                    .finish("/TaskHubSidecarService/QueryInstances", result)
            })
            .await
    }

    /// Resolve an entity checkpoint only when state is requested.
    ///
    /// # Errors
    /// Propagates request, identity and resolution errors.
    pub async fn get_entity(
        &mut self,
        id: &EntityId,
        include: bool,
    ) -> Result<Option<EntityMetadata>> {
        let Some(mut entity) = self.client.get_entity(id, include).await? else {
            return Ok(None);
        };
        ensure!(
            entity.instance_id == id.to_string(),
            "unexpected entity identity"
        );
        if include {
            self.codec.hydrate_async(&mut entity).await?;
        } else {
            entity.serialized_state = None;
        }
        Ok(Some(entity))
    }

    /// Fetch one entity page, respecting state exclusion and preserving the cursor.
    ///
    /// # Errors
    /// Propagates query and resolution errors.
    pub async fn query_entities(&mut self, query: &EntityQuery) -> Result<QueryEntitiesResponse> {
        let mut page = self.client.query_entities(query).await?;
        if query.exclude_state {
            for row in &mut page.entities {
                row.serialized_state = None;
            }
        } else {
            self.codec.hydrate_async(&mut page).await?;
        }
        Ok(page)
    }

    /// Deliver history in order. A later error does not undo handler effects.
    /// Query limits apply only while waiting for a requested execution ID.
    ///
    /// # Errors
    /// Propagates request, stream, execution, prefix limit, store and handler errors.
    pub async fn stream_history(
        &mut self,
        id: &str,
        query: &HistoryQuery,
        handler: impl FnMut(HistoryEvent) -> Result<()>,
    ) -> Result<()> {
        self.codec
            .stream_history_with(
                id,
                query,
                async |body| {
                    let request = self.client.request(body).await?;
                    Ok(self
                        .client
                        .rpc
                        .stream_instance_history(request)
                        .await?
                        .into_inner())
                },
                handler,
            )
            .await
    }

    /// Fetch bounded history and resolve its payloads in service order.
    ///
    /// # Errors
    /// Propagates request, stream, history validation and resolution errors.
    pub async fn history(&mut self, id: &str, query: &HistoryQuery) -> Result<HistorySnapshot> {
        self.codec
            .history_async_with(id, query, async |body| {
                let request = self.client.request(body).await?;
                Ok(self
                    .client
                    .rpc
                    .stream_instance_history(request)
                    .await?
                    .into_inner())
            })
            .await
    }
}

fn permanent(error: PayloadError) -> Result<TaskFailureDetails, PayloadError> {
    let message = match &error {
        PayloadError::TooLarge { size, maximum } => {
            format!("large payload of {size} bytes exceeds {maximum} bytes")
        }
        PayloadError::Integrity => "large payload size or SHA-256 mismatch".to_owned(),
        _ => error.to_string(),
    };
    error.failure_details(&message).ok_or(error)
}

/// Reject incompatible workflow metadata before resolving any application values.
/// Call before opening a required stream. The response adapter checks the completed history again.
///
/// # Errors
/// Rejects unsupported reorder windows and incompatible orchestration names or versions.
pub fn check_registration<W: Workflow>(request: &OrchestratorRequest) -> Result<()> {
    if let Some(window) = request
        .entity_parameters
        .as_ref()
        .and_then(|p| p.entity_message_reorder_window.as_ref())
    {
        ensure!(
            window.seconds == 0 && window.nanos == 0,
            "unsupported entity reorder window"
        );
    }
    let past = if request.requires_history_streaming {
        &[][..]
    } else {
        &request.past_events[..]
    };
    let mut started = false;
    for record in request.new_events.iter().chain(past) {
        match &record.event_type {
            Some(Event::ExecutionStarted(start)) => {
                ensure!(
                    start.name == W::NAME
                        && start.version.as_deref().unwrap_or_default() == W::VERSION,
                    "unregistered workflow version"
                );
                started = true;
            }
            Some(Event::ExecutionRewound(rewind))
                if rewind.name.as_deref().is_some_and(|s| !s.is_empty()) =>
            {
                ensure!(
                    rewind.name.as_deref() == Some(W::NAME)
                        && rewind.version.as_deref().unwrap_or_default() == W::VERSION,
                    "unregistered rewind version"
                );
            }
            _ => {}
        }
    }
    ensure!(
        started || request.requires_history_streaming,
        "missing execution start"
    );
    Ok(())
}

fn oversized(kind: &str, error_type: &str, size: usize, maximum: usize) -> TaskFailureDetails {
    let mib = |bytes: usize| bytes as f64 / (1024.0 * 1024.0);
    TaskFailureDetails {
        error_type: error_type.to_owned(),
        error_message: format!(
            "{kind} exceeds the {:.2} MiB worker completion bound: {:.2} MiB; \
             configure large-payload externalization or reduce the payload size",
            mib(maximum),
            mib(size),
        ),
        is_non_retriable: true,
        ..Default::default()
    }
}

impl<S: AsyncPayloadStore> PayloadCodec<'_, S> {
    /// Prepare an activity completion after registration checks and input resolution.
    /// Application failures become normal activity failures. Permanent storage failures
    /// replace the result. Send a successful return exactly once.
    ///
    /// # Errors
    /// Returns registration, transient storage, cancellation and unsendable envelope errors
    /// to the worker for abandonment.
    pub async fn activity_response<W: Workflow>(
        &self,
        workflow: &W,
        mut request: ActivityRequest,
        token: String,
        limits: WorkerLimits,
    ) -> Result<ActivityResponse> {
        ensure!(
            W::ACTIVITIES.contains(&request.name.as_str())
                && request.version.as_deref() == Some(W::VERSION),
            "unregistered activity version"
        );
        let instance = request
            .orchestration_instance
            .take()
            .context("missing instance")?
            .instance_id;
        ensure!(!instance.is_empty(), "missing activity instance ID");
        let mut response = ActivityResponse {
            instance_id: instance,
            task_id: request.task_id,
            completion_token: token,
            ..Default::default()
        };
        match self.hydrate_async(&mut request).await {
            Err(error) => response.failure_details = Some(permanent(error)?),
            Ok(()) => {
                let result = decode(request.input).and_then(|input| {
                    workflow.activity(&response.instance_id, request.task_id, &request.name, input)
                });
                match result {
                    Ok(output) => {
                        response.result = Some(output.to_string());
                        if let Err(error) = self
                            .externalize_async(&mut response.result, Some(&response.instance_id))
                            .await
                        {
                            response.result = None;
                            response.failure_details = Some(permanent(error)?);
                        }
                    }
                    Err(error) => response.failure_details = Some(failure(error)),
                }
            }
        }
        let size = response.encoded_len();
        let limit = limits.completion_bytes();
        if size > limit {
            response.result = None;
            response.failure_details = Some(oversized(
                "activity response",
                "ActivityResponseTooLarge",
                size,
                limit,
            ));
            ensure!(
                response.encoded_len() <= limit,
                "activity failure exceeds completion limit"
            );
        }
        Ok(response)
    }

    /// The locks to release after a permanent failure stopped the loading at one field. The
    /// fields after it are still unread, so load the entity messages that can hold a lock
    /// request. Never load the failed field again.
    pub(crate) async fn unread_locks(
        &self,
        request: &mut OrchestratorRequest,
        failed: usize,
    ) -> Result<HeldLocks, PayloadError> {
        // The position of a field does not name its event, so compare addresses.
        let messages: HashMap<usize, bool> = request
            .past_events
            .iter()
            .chain(&request.new_events)
            .filter_map(|event| match &event.event_type {
                Some(Event::EventSent(sent)) if sent.instance_id.starts_with('@') => {
                    let input = std::ptr::from_ref(sent.input.as_ref()?).addr();
                    Some((input, sent.name != "release"))
                }
                _ => None,
            })
            .collect();
        let mut lost = 0;
        for (position, field) in self.fields(request).into_iter().enumerate().skip(failed) {
            let Some(&request) = messages.get(&std::ptr::from_ref(field).addr()) else {
                continue;
            };
            if position > failed {
                match self.load(field).await {
                    Err(error) if error.is_permanent() => {}
                    result => {
                        result?;
                        continue;
                    }
                }
            }
            lost += usize::from(request);
        }
        let locks = held_locks(request);
        Ok(if is_rewind(request) {
            locks
        } else {
            locks.with_unloaded(lost)
        })
    }

    /// Resolve a complete turn, run deterministic replay or a terminal rewind, and offload
    /// the final response before applying the worker completion limit.
    ///
    /// # Errors
    /// Rejects incomplete histories, incompatible registrations, invalid replay, transient
    /// storage failures and unsendable failure envelopes. The caller must abandon such items.
    pub async fn orchestration_response<W: Workflow>(
        &self,
        workflow: &W,
        mut request: OrchestratorRequest,
        token: String,
        limits: WorkerLimits,
    ) -> Result<Completion> {
        ensure!(
            !request.requires_history_streaming,
            "incomplete orchestration history"
        );
        check_registration::<W>(&request)?;
        let trace = request.orchestration_trace_context.take();
        if let Err((failed, error)) = self.hydrate_until_error(&mut request).await {
            let details = permanent(error)?;
            let locks = self.unread_locks(&mut request, failed).await?;
            let response = OrchestratorResponse {
                instance_id: request.instance_id,
                completion_token: token,
                orchestration_trace_context: trace,
                ..Default::default()
            };
            return Ok(fail_completion(
                response,
                details,
                limits.completion_bytes(),
                locks,
            )?);
        }
        // A lock request can be behind a reference until now.
        let locks = held_locks(&request);
        let mut response = if let Some(mut rewrite) = terminal_rewind::<W>(&request)? {
            rewrite.completion_token = token;
            rewrite
        } else {
            replay(workflow, request, token)?
        };
        response.orchestration_trace_context = response.orchestration_trace_context.or(trace);
        let instance = response.instance_id.clone();
        if let Err(error) = self.externalize_async(&mut response, Some(&instance)).await {
            return Ok(fail_completion(
                response,
                permanent(error)?,
                limits.completion_bytes(),
                locks,
            )?);
        }
        Ok(limits.complete(response, locks)?)
    }
}

// A batch-level failure is retryable. Permanent faults must instead reject individual
// operations, or the service will execute the same bad input indefinitely.
fn reject_operations(
    result: &mut EntityBatchResult,
    details: &TaskFailureDetails,
    preserve: bool,
    timestamps: bool,
) {
    result.actions.clear();
    result.failure_details = None;
    let now = timestamps.then(|| prost_types::Timestamp::from(SystemTime::now()));
    for operation in &mut result.results {
        let (start, end) = match &operation.result_type {
            Some(Outcome::Failure(_)) if preserve => continue,
            Some(Outcome::Success(success)) if preserve => {
                (success.start_time_utc, success.end_time_utc)
            }
            _ => (now, now),
        };
        operation.result_type = Some(Outcome::Failure(OperationResultFailure {
            failure_details: Some(details.clone()),
            start_time_utc: start,
            end_time_utc: end,
        }));
    }
}

impl<S: AsyncPayloadStore> PayloadCodec<'_, S> {
    /// Resolve an admitted entity batch and offload its results. The worker supplies its
    /// existing executor and performs registration checks before calling this method.
    /// Preserve the exact original state and routing when a permanent error rejects the batch.
    ///
    /// # Errors
    /// Returns invalid routing, cancellation, executor or unsendable completion errors.
    /// A transient store error instead produces a retryable batch-level response.
    pub async fn entity_response(
        &self,
        mut batch: EntityBatchRequest,
        routes: Vec<OperationInfo>,
        token: String,
        maximum: usize,
        execute: impl AsyncFnOnce(EntityBatchRequest, Vec<OperationInfo>) -> Result<EntityBatchResult>,
    ) -> Result<EntityBatchResult> {
        batch.instance_id.parse::<EntityId>()?;
        let count = batch.operations.len();
        ensure!(
            routes.is_empty()
                || (routes.len() == count
                    && batch
                        .operations
                        .iter()
                        .zip(&routes)
                        .all(|(op, info)| op.request_id == info.request_id)),
            "invalid entity routes"
        );
        let instance = batch.instance_id.clone();
        let mut original = batch.entity_state.clone();
        let (mut result, fault) = match self.hydrate_async(&mut batch).await {
            Err(error) => (EntityBatchResult::default(), Some(error)),
            Ok(()) => {
                let mut result = execute(batch, routes.clone()).await?;
                if result.failure_details.is_some() {
                    ensure!(
                        result.results.is_empty()
                            && result.actions.is_empty()
                            && result.entity_state.is_none(),
                        "invalid entity framework failure"
                    );
                    result.completion_token = token;
                    if result.encoded_len() <= maximum {
                        return Ok(result);
                    }
                    // Keep the original checkpoint inline unless even the compact
                    // rejection cannot fit. Normal output thresholds do not apply.
                    result.operation_infos = routes;
                    let size = result.encoded_len();
                    result.results.resize_with(count, OperationResult::default);
                    result.entity_state = original;
                    return self.bound_rollback(result, &instance, size, maximum).await;
                }
                ensure!(
                    result.results.len() == count
                        && result.results.iter().all(|op| op.result_type.is_some()),
                    "invalid entity result count"
                );
                let error = self
                    .externalize_async(&mut result, Some(&instance))
                    .await
                    .err();
                (result, error)
            }
        };
        result.completion_token = token;
        result.operation_infos = routes;
        let rolled_back = fault.is_some();
        if let Some(error) = fault {
            match permanent(error) {
                Ok(details) => {
                    result.entity_state = original.take();
                    result.results.resize_with(count, OperationResult::default);
                    reject_operations(&mut result, &details, true, true);
                }
                Err(error @ PayloadError::Cancelled(_)) => return Err(error.into()),
                Err(error) => {
                    let failure = EntityBatchResult {
                        completion_token: result.completion_token,
                        failure_details: Some(TaskFailureDetails {
                            error_type: "PayloadError".into(),
                            error_message: error.to_string(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    };
                    ensure!(
                        failure.encoded_len() <= maximum,
                        "entity failure exceeds completion limit"
                    );
                    return Ok(failure);
                }
            }
        }
        let size = result.encoded_len();
        if size <= maximum {
            return Ok(result);
        }
        if !rolled_back {
            result.entity_state = original;
        }
        self.bound_rollback(result, &instance, size, maximum).await
    }

    async fn bound_rollback(
        &self,
        mut result: EntityBatchResult,
        instance: &str,
        size: usize,
        maximum: usize,
    ) -> Result<EntityBatchResult> {
        let mut details = oversized("entity batch result", "EntityResultTooLarge", size, maximum);
        reject_operations(&mut result, &details, true, true);
        if result.encoded_len() > maximum {
            details.error_message.clear();
            reject_operations(&mut result, &details, false, true);
        }
        if result.encoded_len() > maximum {
            reject_operations(&mut result, &details, false, false);
        }
        if result.encoded_len() > maximum
            && let Some(store) = self.store
        {
            // Only an otherwise unsendable rollback may offload state below the threshold.
            for field in self.plan(&mut result.entity_state, true)? {
                let location = store.upload_async(field.as_bytes(), Some(instance)).await?;
                *field = self.replacement(field.as_bytes(), location)?;
            }
        }
        ensure!(
            result.encoded_len() <= maximum,
            "entity state and routes exceed completion limit"
        );
        Ok(result)
    }
}
