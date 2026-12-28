//! Opt-in, sequential entity processing on a dedicated DTS work stream.
//!
//! The workflow worker keeps its existing subscription. Give this stream its
//! own client handle and worker ID. Keep side effects in the returned batch
//! because the service may redeliver work after an unknown acknowledgement.
//!
//! # Examples
//!
//! ```no_run
//! use durabletask::{Client, entity_dispatch::EntityRegistry, entity_worker::EntityWorker,
//!     worker_drain::worker_run};
//! # async fn example(client: &mut Client) -> anyhow::Result<()> {
//! let mut registry = EntityRegistry::default();
//! registry.register("counter", |ctx| {
//!     let count = ctx.state::<u64>()?.unwrap_or_default() + 1;
//!     ctx.set_state(&count)?;
//!     Ok(Some(count))
//! })?;
//! let (run, _stop) = worker_run();
//! EntityWorker::new(registry)?.run(client, "entities", Default::default(),
//!     Default::default(), run, || true).await
//! # }
//! ```

use crate::{
    Client, EntityId,
    delivery_tracing::{EntityDelivery, EntityTracer},
    entity_dispatch::EntityRegistry,
    resilience::{StreamEnd, WorkerPolicy},
    streamed_history::WorkerLimits,
    wire::{
        ActivityFilter, EntityBatchRequest, EntityBatchResult, EntityFilter, GetWorkItemsRequest,
        OperationInfo, OperationResultFailure, OrchestrationFilter, TaskFailureDetails, WorkItem,
        WorkItemFilters, operation_result::ResultType as Outcome, work_item::Request,
    },
    worker::{REJECT_ALL, exact, receive},
    worker_drain::WorkerRun,
};
use anyhow::{Context as _, Result, bail, ensure};
use prost::Message;
use std::sync::Arc;

/// A fixed set of exact entity registrations on one entity-only stream.
///
/// V2 deliveries supply operation routing. Enable [`Self::with_legacy_batches`]
/// only for services that also issue legacy batches.
pub struct EntityWorker {
    registry: Arc<EntityRegistry>,
    filters: Vec<EntityFilter>,
    legacy: bool,
    tracing: Option<EntityTracer>,
}

impl EntityWorker {
    /// Freeze the registry and subscribe using its invariant entity names.
    ///
    /// # Errors
    /// Rejects an empty registry, wildcard names, NULs and surrounding whitespace.
    /// Empty wire filters would subscribe to all names of that kind.
    pub fn new(registry: EntityRegistry) -> Result<Self> {
        let mut filters = Vec::new();
        for name in registry.names() {
            ensure!(exact(name), "entity worker requires exact entity names");
            filters.push(EntityFilter { name: name.into() });
        }
        ensure!(!filters.is_empty(), "entity registry is empty");
        filters.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(Self {
            registry: Arc::new(registry),
            filters,
            legacy: false,
            tracing: None,
        })
    }

    /// Accept V1 batches with property-based signal flags and no DTS routes.
    #[must_use]
    pub fn with_legacy_batches(mut self) -> Self {
        self.legacy = true;
        self
    }

    /// Reserve a root for each V2 operation and publish after acceptance.
    #[must_use]
    pub fn with_tracing(mut self, tracer: EntityTracer) -> Self {
        self.tracing = Some(tracer);
        self
    }

    /// Execute a V2 request for a custom transport. Pass the result to
    /// [`EntityDelivery::submit`] for a single acknowledgement attempt.
    ///
    /// # Errors
    /// Rejects invalid leases, routes, registrations or unsendable completions.
    pub async fn prepare_v2(
        &self,
        request: crate::wire::EntityRequest,
        token: &str,
        max: usize,
    ) -> Result<(EntityBatchResult, EntityDelivery)> {
        ensure!(!token.is_empty(), "missing completion token");
        self.prepare(Request::EntityRequestV2(request), token, max)
            .await
    }

    fn subscription(&self) -> GetWorkItemsRequest {
        GetWorkItemsRequest {
            max_concurrent_entity_work_items: 1,
            work_item_filters: Some(WorkItemFilters {
                orchestrations: vec![OrchestrationFilter::new(REJECT_ALL, &[])],
                activities: vec![ActivityFilter::new(REJECT_ALL, &[])],
                entities: self.filters.clone(),
            }),
            ..Default::default()
        }
    }

    /// Run one stream until stopped or until the callback returns false.
    ///
    /// The callback runs once after each confirmed entity completion, including
    /// framework failures. Only the completion byte limit applies to entities.
    /// Request shutdown through [`crate::worker_drain::WorkerHandle::stop`]
    /// and keep polling this future to drain a running synchronous handler.
    ///
    /// # Errors
    /// Returns handshake, intake, invalid delivery, unsendable completion and
    /// settlement errors. A failed acknowledgement has an unknown outcome.
    /// The caller controls reconnection and backoff.
    pub async fn run(
        &self,
        client: &mut Client,
        worker_id: &str,
        policy: WorkerPolicy,
        limits: WorkerLimits,
        run: WorkerRun,
        mut keep_running: impl FnMut() -> bool,
    ) -> Result<()> {
        // Use concrete futures so a Send callback also gives a Send worker.
        let mut intake = run.intake();
        let result = async {
            let open = async {
                ensure!(
                    !worker_id.trim().is_empty(),
                    "explicit entity worker ID required"
                );
                client
                    .open_worker_stream(worker_id, policy, self.subscription())
                    .await
            };
            let Some(mut stream) = intake.accept(open).await? else {
                return Ok(());
            };
            let mut saw_message = false;
            while let Some(delivery) = intake.accept(receive(policy, stream.message())).await? {
                let item = delivery.ok_or_else(|| StreamEnd::classify(saw_message, false))?;
                saw_message = true;
                if matches!(item.request, Some(Request::HealthPing(_))) {
                    continue;
                }
                ensure!(
                    !item.completion_token.is_empty(),
                    "missing completion token"
                );
                if intake.stopped() {
                    return client.abandon_received(item).await;
                }
                self.settle(client, item, limits.completion_bytes()).await?;
                if !keep_running() {
                    break;
                }
            }
            Ok(())
        }
        .await;
        run.finish(result)
    }

    pub(crate) async fn settle(
        &self,
        client: &mut Client,
        item: WorkItem,
        max: usize,
    ) -> Result<()> {
        if !matches!(
            item.request,
            Some(Request::EntityRequest(_) | Request::EntityRequestV2(_))
        ) {
            client.abandon_received(item).await?;
            bail!("unexpected work item on entity stream")
        }
        let token = item.completion_token;
        let request = item.request.context("missing entity request")?;
        let (result, delivery) = match self.prepare(request, &token, max).await {
            Ok(result) => result,
            Err(error) => {
                client
                    .abandon_entity(token)
                    .await
                    .context("abandon rejected entity delivery")?;
                return Err(error);
            }
        };
        // After this boundary a transport failure can mean the service applied
        // the result. A second settlement could replay committed effects.
        delivery
            .submit(result, |result| async move {
                let request = client.request(result).await?;
                client
                    .rpc
                    .complete_entity_task(request)
                    .await
                    .context("complete entity task")?;
                Ok(())
            })
            .await
    }

    async fn prepare(
        &self,
        request: Request,
        token: &str,
        max: usize,
    ) -> Result<(EntityBatchResult, EntityDelivery)> {
        let (batch, routes) = match request {
            Request::EntityRequestV2(request) => request.into_batch()?,
            Request::EntityRequest(batch) if self.legacy => (batch, Vec::new()),
            Request::EntityRequest(_) => bail!("legacy entity batches are disabled"),
            _ => bail!("expected an entity request"),
        };
        let id = batch.instance_id.parse::<EntityId>()?;
        ensure!(
            self.filters
                .binary_search_by(|filter| filter.name.as_str().cmp(id.name()))
                .is_ok(),
            "unregistered entity delivery"
        );

        // Keep the lease outside the task for framework failures and
        // abandonment. The blocking pool owns the synchronous factory and batch.
        let registry = Arc::clone(&self.registry);
        let lease = token.to_owned();
        let delivery = Arc::new(EntityDelivery::reserve(
            self.tracing.as_ref(),
            &id,
            &batch,
            &routes,
            token,
            max,
        ));
        let pending = Arc::clone(&delivery);
        let result = match tokio::task::spawn_blocking(move || {
            execute(&registry, batch, routes, lease, max, &pending)
        })
        .await
        {
            Ok(result) => result,
            Err(error) if error.is_panic() => framework_failure(error.into(), token, max),
            Err(error) => Err(error).context("entity executor cancelled"),
        }?;
        let delivery = Arc::into_inner(delivery).context("entity execution still active")?;
        Ok((result, delivery))
    }
}

fn framework_failure(error: anyhow::Error, token: &str, max: usize) -> Result<EntityBatchResult> {
    let mut details = crate::failure_properties::from_error(&error, |_| Default::default());
    details.error_message = format!("{error:#}");
    let result = EntityBatchResult {
        completion_token: token.into(),
        failure_details: Some(details),
        ..Default::default()
    };
    ensure!(
        result.encoded_len() <= max,
        "entity framework failure exceeds completion bound"
    );
    Ok(result)
}

fn execute(
    registry: &EntityRegistry,
    batch: EntityBatchRequest,
    routes: Vec<OperationInfo>,
    token: String,
    max: usize,
    delivery: &EntityDelivery,
) -> Result<EntityBatchResult> {
    // The registry consumes the batch. Preserve the exact original bytes for
    // rollback if the new state, output, actions or routing exceed the budget.
    let original = batch.entity_state.clone();
    let mut result =
        match registry.execute_batch_traced(batch, routes, token.clone(), Some(delivery)) {
            Ok(result) => result,
            Err(error) => return framework_failure(error, &token, max),
        };
    let size = result.encoded_len();
    if size <= max {
        return Ok(result);
    }
    result.entity_state = original;
    result.actions.clear();
    // Preserve existing failures, including retryability, whenever they fit.
    let mut details = TaskFailureDetails {
        error_type: "EntityResultTooLarge".into(),
        error_message: format!(
            "Entity completion of {size} bytes exceeds the worker limit of {max} bytes. Reduce the payload size."
        ),
        is_non_retriable: true,
        ..Default::default()
    };
    for op in &mut result.results {
        let Some(Outcome::Success(success)) = &op.result_type else {
            continue;
        };
        op.result_type = Some(Outcome::Failure(OperationResultFailure {
            failure_details: Some(details.clone()),
            start_time_utc: success.start_time_utc,
            end_time_utc: success.end_time_utc,
        }));
    }
    if result.encoded_len() > max {
        details.error_message = String::new();
        for op in &mut result.results {
            if let Some(Outcome::Failure(failure)) = &mut op.result_type {
                failure.failure_details = Some(details.clone());
            }
        }
    }
    if result.encoded_len() > max {
        for op in &mut result.results {
            if let Some(Outcome::Failure(failure)) = &mut op.result_type {
                failure.start_time_utc = None;
                failure.end_time_utc = None;
            }
        }
    }
    ensure!(
        result.encoded_len() <= max,
        "entity state and routes exceed completion bound"
    );
    Ok(result)
}
