//! Scheduler credential refresh, system workflow registration and delivery barriers.
//! Adapted from Microsoft durabletask-go/durabletaskscheduler and its batch tests.
//! Each barrier belongs to one task hub. Use it only with that hub's worker stream.

use crate::{
    EntityId, Workflow,
    connection_options::ConnectionOptions,
    resource_id::{AsyncCredential, Clock, Options, Role, Scheduler, Token},
    scheduled_models::{ScheduleQuery, ScheduleState},
    schedules::{
        ScheduleBackend, ScheduleClient, ScheduleOperation, SchedulePage, ScheduledTask,
        ScheduledTaskClient, register_schedule_entity,
    },
    task_registry::TaskRegistry,
    wire::{
        AbandonOrchestrationTaskRequest, CreateInstanceRequest, EntityMetadata, HistoryChunk,
        HistoryEvent, OrchestrationState, OrchestratorRequest, OrchestratorResponse,
        QueryEntitiesRequest, QueryEntitiesResponse, WorkItem, history_event::EventType as Event,
        work_item::Request,
    },
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    future::{Future, pending},
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{Mutex, oneshot, watch};
use tonic::{Status, metadata::MetadataMap};

/// Install the unversioned schedule workflows. The deployment version applies
/// to the scheduled target only.
pub fn register_scheduled_tasks(registry: &mut TaskRegistry, default_version: &str) -> Result<()> {
    let snapshot = registry.snapshot();
    for name in [ScheduleOperation::NAME, ScheduledTask::NAME] {
        ensure!(
            !snapshot
                .orchestrators
                .iter()
                .any(|key| key.version.is_empty()
                    && crate::worker_options::lower(&key.name)
                        == crate::worker_options::lower(name)),
            "schedule workflow already registered"
        );
    }
    register_schedule_entity(&mut registry.entities, default_version)?;
    registry.add_orchestrator(
        ScheduleOperation::NAME,
        ScheduleOperation::VERSION,
        ScheduleOperation::ACTIVITIES,
        Some(Box::new(|ctx, value| {
            ScheduleOperation.run(ctx.context, value)
        })),
    )?;
    registry.add_orchestrator(
        ScheduledTask::NAME,
        ScheduledTask::VERSION,
        ScheduledTask::ACTIVITIES,
        Some(Box::new(|ctx, value| ScheduledTask.run(ctx.context, value))),
    )
}

/// Check a hydrated continue-as-new redelivery before admitting it to replay.
/// Payloads in the expected sequence are decoded strings.
pub fn validate_redelivery(
    request: &OrchestratorRequest,
    execution: &str,
    timer_id: i32,
    expected: &[(&str, &str)],
) -> Result<()> {
    ensure!(
        !request.requires_history_streaming,
        "history must be hydrated"
    );
    ensure!(
        !execution.is_empty() && request.execution_id.as_deref() == Some(execution),
        "execution changed"
    );
    for record in &request.past_events {
        match record
            .event_type
            .as_ref()
            .context("missing history record")?
        {
            Event::TimerFired(_)
            | Event::EventRaised(_)
            | Event::ExecutionSuspended(_)
            | Event::ExecutionResumed(_) => bail!("batch already committed or suspended"),
            _ => (),
        }
    }
    let mut timer = false;
    let mut remaining = expected.iter();
    for record in &request.new_events {
        match record
            .event_type
            .as_ref()
            .context("missing history record")?
        {
            Event::ExecutionSuspended(_) | Event::ExecutionResumed(_) => {
                bail!("suspension in redelivery")
            }
            Event::TimerFired(t) => {
                ensure!(!timer && t.timer_id == timer_id, "unexpected timer");
                timer = true;
            }
            Event::EventRaised(e) => {
                ensure!(timer, "event before timer");
                let &(name, value) = remaining.next().context("unexpected event")?;
                let payload: String =
                    serde_json::from_str(e.input.as_deref().context("missing payload")?)?;
                ensure!(name == e.name && value == payload, "event mismatch");
            }
            _ => (),
        }
    }
    ensure!(timer && remaining.len() == 0, "incomplete timer batch");
    Ok(())
}

/// Wait for a single delivery containing all expected external events. The
/// barrier keeps only expected values and a completion bit across deliveries.
pub struct CommitBarrier {
    instance: String,
    worker: String,
    expected: Vec<(String, String)>,
    committed: watch::Sender<bool>,
}
impl CommitBarrier {
    pub fn new(instance: &str, worker: &str, events: &[(&str, &str)]) -> Result<Self> {
        ensure!(
            !instance.is_empty() && !worker.is_empty() && !events.is_empty(),
            "missing delivery identity or events"
        );
        let expected = events
            .iter()
            .map(|&(name, value)| Ok((name.to_owned(), serde_json::to_string(value)?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            instance: instance.into(),
            worker: worker.into(),
            expected,
            committed: watch::channel(false).0,
        })
    }
    /// Each delivery borrows its own completion token until its last attempt.
    pub fn observe<'a>(&'a self, worker: &str, item: &'a WorkItem) -> Option<Delivery<'a>> {
        let Request::OrchestratorRequest(req) = item.request.as_ref()? else {
            return None;
        };
        if self.worker != worker
            || req.instance_id != self.instance
            || item.completion_token.is_empty()
        {
            return None;
        }
        let mut delivery = Delivery {
            barrier: self,
            token: &item.completion_token,
            seen: vec![false; self.expected.len()],
            streaming: req.requires_history_streaming,
        };
        // The stream replaces any inline past.
        if !delivery.streaming {
            delivery.include(&req.past_events);
        }
        delivery.include(&req.new_events);
        Some(delivery)
    }
    /// Already committed history takes precedence over caller cancellation.
    pub async fn wait(&self, cancel: impl Future<Output = ()>) -> bool {
        let mut rx = self.committed.subscribe();
        tokio::select! {biased;
            done=rx.wait_for(|v|*v)=>done.is_ok(),
            ()=cancel=>false
        }
    }
}

pub struct Delivery<'a> {
    barrier: &'a CommitBarrier,
    token: &'a str,
    seen: Vec<bool>,
    streaming: bool,
}
impl Delivery<'_> {
    fn include(&mut self, events: &[HistoryEvent]) {
        for record in events {
            if let Some(Event::EventRaised(e)) = &record.event_type {
                for (seen, (name, value)) in self.seen.iter_mut().zip(&self.barrier.expected) {
                    if !*seen && e.name == *name && e.input.as_ref() == Some(value) {
                        *seen = true;
                        break;
                    }
                }
            }
        }
    }
    /// Attach the completed history stream for this delivery exactly once.
    pub fn finish_history(&mut self, chunks: &[HistoryChunk]) -> Result<()> {
        ensure!(self.streaming, "no pending stream");
        for chunk in chunks {
            self.include(&chunk.events);
        }
        self.streaming = false;
        Ok(())
    }
    /// Forward the actual completion outcome. Failed attempts can be retried.
    pub async fn complete<T, E>(
        &self,
        ack: &OrchestratorResponse,
        rpc: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let result = rpc.await?;
        if !self.streaming
            && self.seen.iter().all(|v| *v)
            && ack.instance_id == self.barrier.instance
            && ack.completion_token == self.token
            && ack.num_events_processed.is_none()
            && !ack.requires_history
        {
            self.barrier.committed.send_replace(true);
        }
        Ok(result)
    }
}

/// Hold the first successful completion for one instance while another worker
/// arranges redelivery. Dropping the release sender cancels only the hold.
pub struct CompletionGate {
    instance: String,
    observed: Option<oneshot::Sender<OrchestratorResponse>>,
    release: oneshot::Receiver<()>,
    canceled: bool,
}
impl CompletionGate {
    pub fn new(
        instance: &str,
    ) -> (
        Self,
        oneshot::Receiver<OrchestratorResponse>,
        oneshot::Sender<()>,
    ) {
        let (tx, rx) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        (
            Self {
                instance: instance.into(),
                observed: Some(tx),
                release: wait,
                canceled: false,
            },
            rx,
            release,
        )
    }
    pub async fn complete<T, E>(
        &mut self,
        response: &OrchestratorResponse,
        rpc: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let result = rpc.await?;
        if response.instance_id == self.instance
            && let Some(sender) = self.observed.take()
        {
            let mut snapshot = response.clone();
            snapshot.completion_token.clear();
            self.canceled = sender.send(snapshot).is_err() || (&mut self.release).await.is_err();
        }
        Ok(result)
    }
    pub fn canceled(&self) -> bool {
        self.canceled
    }
}

/// Observe the successful abandonment of one specific delivery.
pub struct Abandonment<'a> {
    token: &'a str,
    acknowledged: bool,
}
impl<'a> Abandonment<'a> {
    pub fn new(token: &'a str) -> Self {
        Self {
            token,
            acknowledged: false,
        }
    }
    pub async fn abandon<T, E>(
        &mut self,
        request: &AbandonOrchestrationTaskRequest,
        rpc: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let result = rpc.await?;
        self.acknowledged |= !self.token.is_empty() && request.completion_token == self.token;
        Ok(result)
    }
    pub fn acknowledged(&self) -> bool {
        self.acknowledged
    }
}

/// Absolute Unix seconds. A missing expiry (zero) gives one second of reuse.
pub struct AccessToken {
    pub token: Token,
    pub refresh_on: Option<u64>,
}
/// Receives the validated resource scope. Provider errors are never forwarded
/// verbatim because they may include credential material.
pub type RefreshProvider =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<AccessToken>> + Send>> + Send + Sync>;

struct Cached {
    token: Token,
    refresh_after: u64,
}
impl Cached {
    fn checked(access: AccessToken, now: u64) -> Result<Self, &'static str> {
        let AccessToken {
            mut token,
            refresh_on,
        } = access;
        let minimum = now.saturating_add(1);
        if token.expires_on == 0 {
            token.expires_on = minimum;
        }
        if token.expires_on <= now {
            return Err("expired access token");
        }
        if token.value.is_empty() || !token.value.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid access token");
        }
        let refresh_after = refresh_on
            .filter(|t| *t != 0)
            .unwrap_or_else(|| token.expires_on.saturating_sub(300))
            .max(minimum)
            .min(token.expires_on);
        Ok(Self {
            token,
            refresh_after,
        })
    }
}
#[derive(Default)]
struct CacheState {
    cached: Option<Cached>,
    failure: Option<(u64, &'static str)>,
    flight: Option<watch::Receiver<()>>,
}
struct Cache {
    clock: Clock,
    scope: String,
    provider: RefreshProvider,
    state: Mutex<CacheState>,
}
impl Cache {
    async fn token(self: &Arc<Self>) -> Result<Token> {
        loop {
            let mut state = self.state.lock().await;
            let now = (self.clock)();
            let valid = state.cached.as_ref().filter(|c| now < c.token.expires_on);
            if let Some(c) = valid.filter(|c| now < c.refresh_after) {
                return Ok(c.token.clone());
            }
            let fallback = valid.map(|c| c.token.clone());
            if let Some((retry, reason)) = state.failure
                && (now < retry || now == u64::MAX)
            {
                return fallback.ok_or_else(|| Status::unavailable(reason).into());
            }
            // Recover when the originating Tokio runtime shut down mid-refresh.
            if state
                .flight
                .as_ref()
                .is_some_and(|rx| rx.has_changed().is_err())
            {
                state.flight = None;
            }
            let mut flight = state
                .flight
                .get_or_insert_with(|| {
                    let (tx, rx) = watch::channel(());
                    let cache = self.clone();
                    tokio::spawn(async move {
                        cache.refresh().await;
                        drop(tx);
                    });
                    rx
                })
                .clone();
            drop(state);
            if let Some(token) = fallback {
                return Ok(token);
            }
            // The sender closes after the cache has been updated. Recheck
            // expiry even if the caller was suspended while waiting.
            let _ = flight.changed().await;
        }
    }
    async fn refresh(&self) {
        let provider = self.provider.clone();
        let scope = self.scope.clone();
        // Isolate provider panics. The timeout drops the provider future,
        // independent of the lifetime of any one metadata request.
        let acquired = tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_secs(300),
                async move { provider(scope).await },
            )
            .await
        })
        .await;
        let mut state = self.state.lock().await;
        let now = (self.clock)();
        let result = match acquired {
            Ok(Ok(Ok(access))) => Cached::checked(access, now),
            _ => Err("temporary token failure: token unavailable"),
        };
        match result {
            Ok(fresh) => {
                state.cached = Some(fresh);
                state.failure = None;
            }
            Err(reason) => {
                state.failure = Some((now.saturating_add(1), reason));
            }
        }
        state.flight = None;
    }
}

/// Per-connection credential refresh with caller-independent cancellation.
/// Use a Tokio runtime with time enabled. No token is acquired at construction.
pub struct SchedulerCredentials {
    scheduler: Scheduler<AsyncCredential>,
    cache: Arc<Cache>,
    agent: tonic::metadata::AsciiMetadataValue,
}
impl SchedulerCredentials {
    /// Validate transport, audience and metadata before constructing the cache.
    pub fn new(options: ConnectionOptions<RefreshProvider>, clock: Clock) -> Result<Self> {
        let prepared = options.prepare(None, |_| bail!("explicit credential required"))?;
        let raw = prepared.scheduler;
        let scope = raw
            .prepare(None, |_| bail!("explicit credential required"))?
            .scope()
            .to_owned();
        let cache = Arc::new(Cache {
            clock: clock.clone(),
            scope,
            provider: raw.credential.context("explicit credential required")?,
            state: Mutex::default(),
        });
        let shared = cache.clone();
        let adapter: AsyncCredential = Arc::new(move |scope| {
            let cache = shared.clone();
            Box::pin(async move {
                ensure!(scope == cache.scope, "scheduler credential scope changed");
                cache.token().await
            })
        });
        let mut rpc = Options::with_credential(&raw.endpoint, &raw.hub, None, adapter);
        rpc.resource_id = raw.resource_id;
        let role = if prepared.worker_id.is_empty() {
            Role::Client
        } else {
            Role::Worker(prepared.worker_id)
        };
        let mut scheduler =
            rpc.scheduler(role, None, |_| bail!("explicit credential required"), clock)?;
        scheduler.use_provider_cache();
        let agent = if prepared.user_agent.is_empty() {
            concat!("durabletask-rust/", env!("CARGO_PKG_VERSION"))
        } else {
            &prepared.user_agent
        }
        .parse()?;
        Ok(Self {
            scheduler,
            cache,
            agent,
        })
    }
    /// Use with Client::scheduler. The client controls transport limits and user agent.
    pub fn into_scheduler(self) -> Scheduler<AsyncCredential> {
        self.scheduler
    }
    pub async fn metadata(&self) -> Result<MetadataMap, Status> {
        self.metadata_until(pending()).await
    }
    /// Cancel only this call's wait. The shared provider continues in the background.
    pub async fn metadata_until(
        &self,
        cancel: impl Future<Output = ()>,
    ) -> Result<MetadataMap, Status> {
        let result = tokio::select! {biased;
            ()=cancel=>return Err(Status::unavailable("context canceled")),
            result=self.scheduler.metadata()=>result
        };
        let mut headers = result.map_err(|err| {
            err.downcast::<Status>()
                .unwrap_or_else(|_| Status::unavailable("token unavailable"))
        })?;
        headers.insert("x-user-agent", self.agent.clone());
        Ok(headers)
    }
    /// Await the current refresh if one exists. Read metadata for the outcome.
    pub async fn wait_for_refresh(&self) {
        let flight = self.cache.state.lock().await.flight.clone();
        if let Some(mut rx) = flight {
            let _ = rx.changed().await;
        }
    }
}

// Microsoft durabletask-go/client/client_grpc_management.go, PurgeInstances.
// Keep the Go completion convention separate from the single-response Python API.
impl crate::Client {
    /// Purge orchestration IDs in batches of at most 500. Validate the complete
    /// list before issuing the first request. Return the total after all batches
    /// finish. Cancellation or a service error can leave earlier deletions committed.
    pub async fn purge_scheduler_batch(
        &mut self,
        ids: &[String],
        recursive: bool,
        interval: Duration,
    ) -> Result<u64> {
        use crate::wire::{InstanceBatch, PurgeInstancesRequest, purge_instances_request::Request};
        ensure!(
            !ids.is_empty() && ids.iter().all(|id| !id.is_empty()),
            crate::ClientError::InvalidArgument
        );
        let mut total = 0_u64;
        for batch in ids.chunks(500) {
            let body = PurgeInstancesRequest {
                request: Some(Request::InstanceBatch(InstanceBatch {
                    instance_ids: batch.to_vec(),
                })),
                recursive,
                is_orchestration: true,
            };
            let count = self.finish_scheduler_purge(body, interval).await?;
            total = total.checked_add(count).context("purge count overflow")?;
        }
        Ok(total)
    }

    /// Purge each matching orchestration in this hub. An empty filter selects
    /// all eligible instances. Bound the entire future with the caller's deadline.
    pub async fn purge_scheduler_filter(
        &mut self,
        filter: crate::PurgeFilter,
        recursive: bool,
        interval: Duration,
    ) -> Result<u64> {
        crate::query::validate_window(filter.created_time_from, filter.created_time_to)
            .map_err(|error| error.context(crate::ClientError::InvalidArgument))?;
        let mut body = crate::Purge::filtered(filter, recursive, None).into_request()?;
        body.is_orchestration = true;
        self.finish_scheduler_purge(body, interval).await
    }

    async fn finish_scheduler_purge(
        &mut self,
        body: crate::wire::PurgeInstancesRequest,
        interval: Duration,
    ) -> Result<u64> {
        let delay = if interval.is_zero() {
            Duration::from_millis(100)
        } else {
            interval
        };
        let mut total = 0_u64;
        loop {
            let page = self.send_purge(body.clone()).await?;
            let count =
                u64::try_from(page.deleted_instance_count).context("negative purge count")?;
            total = total.checked_add(count).context("purge count overflow")?;
            // Older schedulers omit this optional field for a completed operation.
            if page.is_complete != Some(false) {
                return Ok(total);
            }
            tokio::time::sleep(delay).await;
        }
    }
}

impl TaskRegistry {
    /// Drive a single scheduler stream with this registry's inline Go handlers.
    ///
    /// The registry stays borrowed from subscription through drain. Worker options
    /// control routing and advertised capacity. This driver executes serially.
    /// Return false from the observer to stop after a delivery, or signal the
    /// matching worker handle to stop intake and drain an admitted delivery.
    ///
    /// # Errors
    /// Returns configuration, transport, execution and settlement errors.
    /// The caller owns reconnection after the stream ends.
    pub async fn run_worker(
        &self,
        io: &mut impl crate::worker_filters::WorkerIntake,
        worker_id: &str,
        options: crate::worker_options::WorkerOptions,
        run: crate::worker_drain::WorkerRun,
        keep_running: impl FnMut(crate::worker_filters::Outcome) -> bool,
    ) -> Result<()> {
        RegistryWorker::new(self)
            .run(io, worker_id, options, run, keep_running)
            .await
    }
}

/// Inline worker settings shared by all deliveries on a registry stream.
/// Construct a separate worker for each hub or conversion policy.
#[must_use]
pub struct RegistryWorker<'a> {
    tasks: &'a TaskRegistry,
    limits: crate::streamed_history::WorkerLimits,
    converter: Option<&'a (dyn crate::python_codec::DataConverter<serde_json::Value> + Sync)>,
}

impl<'a> RegistryWorker<'a> {
    /// Use the registry's default JSON encoding and SDK message budgets.
    pub fn new(tasks: &'a TaskRegistry) -> Self {
        Self {
            tasks,
            limits: Default::default(),
            converter: None,
        }
    }

    /// Apply the history and completion budgets before acknowledging work.
    pub fn with_limits(mut self, limits: crate::streamed_history::WorkerLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Limit completions to the connected client's send ceiling, including
    /// the lease token. A smaller existing completion budget still applies.
    ///
    /// # Errors
    /// Rejects a nonzero ceiling below the supported minimum.
    pub fn with_client_limits(mut self, client: &crate::Client) -> Result<Self> {
        if let Some((_, send)) = client.message_limits
            && send != 0
            && send < self.limits.completion_bytes()
        {
            self.limits = self.limits.with_completion_bytes(send)?;
        }
        Ok(self)
    }

    /// Use the same converter for activity, workflow and entity payloads.
    /// Registered workflows should use the typed methods on Orchestration.
    pub fn with_data_converter(
        mut self,
        converter: &'a (dyn crate::python_codec::DataConverter<serde_json::Value> + Sync),
    ) -> Self {
        self.converter = Some(converter);
        self
    }

    fn executor(
        &self,
        policy: &crate::worker_options::VersionPolicy,
        interval: i64,
    ) -> crate::task_registry::TaskExecutor<'_> {
        let mut executor = self.tasks.executor().with_maximum_timer_interval(interval);
        executor.policy = policy.clone();
        if let Some(codec) = self.converter {
            executor = executor.with_data_converter(codec);
        }
        executor
    }

    /// Drive one serial stream with the configured limits and converter.
    /// See [TaskRegistry::run_worker] for shutdown and reconnect semantics.
    ///
    /// # Errors
    /// Returns configuration, transport, execution and settlement errors.
    pub async fn run(
        &self,
        io: &mut impl crate::worker_filters::WorkerIntake,
        worker_id: &str,
        mut options: crate::worker_options::WorkerOptions,
        run: crate::worker_drain::WorkerRun,
        keep_running: impl FnMut(crate::worker_filters::Outcome) -> bool,
    ) -> Result<()> {
        // One item runs at a time. Do not hold others that a second worker can run.
        for limit in [
            &mut options.orchestrations,
            &mut options.activities,
            &mut options.entities,
        ] {
            *limit = (*limit).min(1);
        }
        use crate::{
            task_registry::Registration,
            worker_filters::{Admission, Mismatch, TaskVersions},
            worker_options::Registry,
        };
        ensure!(!worker_id.trim().is_empty(), "missing worker ID");
        let snapshot = self.tasks.snapshot();
        fn key(r: &Registration) -> (&str, &str) {
            (&r.name, &r.version)
        }
        let orchestrations: Vec<_> = snapshot.orchestrators.iter().map(key).collect();
        let activities: Vec<_> = snapshot.activities.iter().map(key).collect();
        let entities: Vec<_> = snapshot.entities.iter().map(String::as_str).collect();
        let policy = options.policy.clone();
        let interval = options.timer_ns.unwrap_or_default();
        let admission = Admission::new(
            options,
            Registry {
                orchestrations: &orchestrations,
                activities: &activities,
                entities: &entities,
            },
            Some(TaskVersions {
                strategy: policy.strategy,
                worker: &policy.worker,
                failure: Mismatch::Reject,
            }),
        )?
        .with_limits(self.limits);
        admission
            .run(
                io,
                worker_id,
                run,
                async |item| self.execute(item, &policy, interval).await,
                keep_running,
            )
            .await
    }

    async fn execute(
        &self,
        mut item: WorkItem,
        policy: &crate::worker_options::VersionPolicy,
        interval: i64,
    ) -> Result<crate::worker_filters::Settlement> {
        use crate::{streamed_history::HeldLocks, worker_filters::Settlement};
        let maximum = self.limits.completion_bytes();
        let token = item.completion_token;
        let (batch, routes) = match item.request.take().context("missing request")? {
            Request::OrchestratorRequest(req) => {
                let locks = HeldLocks::capture(&req.past_events, &req.new_events);
                let trace = req.orchestration_trace_context.clone();
                let mut reply = self.executor(policy, interval).orchestrate(req)?;
                reply.orchestration_trace_context = trace;
                reply.completion_token = token;
                return Ok(Settlement::Orchestration(
                    self.limits.complete(reply, locks)?.releasing_locks()?,
                ));
            }
            Request::ActivityRequest(req) => {
                let mut reply = self.executor(policy, interval).activity(req)?;
                reply.completion_token = token;
                return Ok(Settlement::Activity(
                    crate::worker_completion::bounded_activity(reply, maximum)?,
                ));
            }
            Request::EntityRequest(req) => (req, Vec::new()),
            Request::EntityRequestV2(req) => req.into_batch()?,
            Request::HealthPing(_) => bail!("health ping reached executor"),
        };
        // Admission retains the original lease and paces failed batch attempts.
        let reply = crate::payload::PayloadCodec::disabled()
            .entity_response(batch, routes, token, maximum, async |batch, routes| {
                self.executor(policy, interval)
                    .entity_with_routes(batch, routes, String::new())
            })
            .await?;
        Ok(Settlement::Entity(reply))
    }
}

/// A schedule selection scoped to a replaceable backend. Replacing or
/// detaching the connection clears the selection so a mutation cannot
/// accidentally address the same schedule ID in a different hub.
pub struct ScheduleBinding<'a, B> {
    tasks: Option<ScheduledTaskClient<'a, B>>,
    id: String,
}
impl<B> Default for ScheduleBinding<'_, B> {
    fn default() -> Self {
        Self {
            tasks: None,
            id: String::new(),
        }
    }
}
impl<'a, B: ScheduleBackend> ScheduleBinding<'a, B> {
    /// Bind a new connection without carrying an old schedule ID across hubs.
    pub fn attach(&mut self, backend: &'a mut B) {
        self.tasks = Some(ScheduledTaskClient::new(backend));
        self.id.clear();
    }
    /// Invalidate the current connection and its selection.
    pub fn detach(&mut self) {
        self.tasks = None;
        self.id.clear();
    }
    /// Get the attached collection or return an error while disconnected.
    ///
    /// # Errors
    /// Returns an error when no backend is attached.
    pub fn tasks(&mut self) -> Result<&mut ScheduledTaskClient<'a, B>> {
        self.tasks.as_mut().context("no schedule backend attached")
    }
    /// Change the selection after validation. A failed selection clears the
    /// previous ID so a later action cannot use a stale handle.
    ///
    /// # Errors
    /// Returns an error for a disconnected backend or an invalid ID.
    pub fn select(&mut self, id: &str) -> Result<()> {
        self.id.clear();
        self.tasks()?.schedule(id)?;
        self.id.push_str(id);
        Ok(())
    }
    /// Return the selected ID, or an empty string when unbound.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }
    /// Borrow the active handle. Fails without a connection or selection.
    ///
    /// # Errors
    /// Returns an error when disconnected or no valid ID is selected.
    pub fn selected(&mut self) -> Result<ScheduleClient<'_, B>> {
        self.tasks
            .as_mut()
            .context("no schedule backend attached")?
            .schedule(&self.id)
    }
    /// Pause the current schedule.
    ///
    /// # Errors
    /// Propagates binding and service failures.
    pub async fn pause(&mut self) -> Result<()> {
        self.selected()?.pause().await
    }
    /// Read the current schedule.
    ///
    /// # Errors
    /// Propagates binding and service failures.
    pub async fn describe(&mut self) -> Result<ScheduleState> {
        self.selected()?.describe().await
    }
    /// Read one page from the attached hub independently of the selection.
    ///
    /// # Errors
    /// Propagates connection, query, service and decoding errors.
    pub async fn list(
        &mut self,
        query: &ScheduleQuery,
        token: Option<&str>,
    ) -> Result<SchedulePage> {
        self.tasks()?.list(query, token).await
    }
}

/// A nullable host query returned no response envelope.
#[derive(Debug)]
pub struct MissingSchedulePage;
impl std::fmt::Display for MissingSchedulePage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("schedule query returned no result")
    }
}
impl std::error::Error for MissingSchedulePage {}

// Keep request validation, cursor handling and state filtering in ScheduledTaskClient.
// This adapter is private and exists for the duration of a single list call.
struct PageSource<F>(Option<F>);
impl<F, Fut> ScheduleBackend for PageSource<F>
where
    F: FnOnce(QueryEntitiesRequest) -> Fut + Send,
    Fut: Future<Output = Result<Option<QueryEntitiesResponse>>> + Send,
{
    async fn query_schedule_entities(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        let send = self.0.take().context("schedule page already requested")?;
        send(request)
            .await?
            .ok_or_else(|| MissingSchedulePage.into())
    }
    async fn start_schedule_operation(&mut self, _: CreateInstanceRequest) -> Result<String> {
        bail!("query-only schedule transport")
    }
    async fn wait_schedule_operation(
        &mut self,
        _: &str,
        _: Duration,
    ) -> Result<OrchestrationState> {
        bail!("query-only schedule transport")
    }
    async fn read_schedule_entity(&mut self, _: &EntityId) -> Result<Option<EntityMetadata>> {
        bail!("query-only schedule transport")
    }
}
impl ScheduleQuery {
    /// List one page through a host transport that can omit the response
    /// envelope. A present empty page retains its continuation token.
    ///
    /// # Errors
    /// Returns [MissingSchedulePage] for an absent result. Propagates query
    /// validation, transport and decoding errors unchanged.
    pub async fn list_with<Fut>(
        &self,
        token: Option<&str>,
        send: impl FnOnce(QueryEntitiesRequest) -> Fut + Send,
    ) -> Result<SchedulePage>
    where
        Fut: Future<Output = Result<Option<QueryEntitiesResponse>>> + Send,
    {
        let mut backend = PageSource(Some(send));
        ScheduledTaskClient::new(&mut backend)
            .list(self, token)
            .await
    }
}
