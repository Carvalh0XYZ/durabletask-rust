//! Go-compatible local work admission, rejection and completion connections.
//! Adapted from durabletask-go/client/grpc_worker_{processor,connection}.go (Apache-2.0).
//!
//! Send [Admission::subscription]'s request when opening the stream. Drive
//! [Admission::dispatch] once per delivery, inside [crate::worker_drain::WorkerRun::run].
//! Only the admitted callback may hydrate payloads or invoke task handlers.

use crate::{
    Client, EntityId, VersionMatch,
    entity_dispatch::EntityRegistry,
    payload::{PayloadCodec, PayloadPolicy},
    resilience::WorkerPolicy,
    retryable_wait_rpc_error,
    streamed_history::{StreamError, WorkerLimits, fail_completion},
    version_compare::compare_task_versions,
    wire::{
        ActivityResponse, EntityBatchResult, GetWorkItemsRequest, HistoryEvent,
        OrchestratorRequest, OrchestratorResponse, TaskFailureDetails, WorkItem,
        history_event::EventType as Event, work_item::Request,
    },
    worker_completion::held_locks,
    worker_drain::WorkerRun,
    worker_options::{Registry, Selection, VersionPolicy, WorkerOptions, WorkerSubscription},
};
use anyhow::{Context as _, Result, bail, ensure};
use std::{sync::Arc, time::Duration};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};

/// How to handle a delivery outside the executor's version range.
#[derive(Clone, Copy, Debug)]
pub enum Mismatch {
    /// Leave the work for another worker.
    Reject,
    /// Complete with a permanent version error.
    Fail,
}

/// Executor-side task version policy, independent of scheduler filtering.
#[derive(Clone, Copy, Debug)]
pub struct TaskVersions<'a> {
    /// Comparison with the worker version.
    pub strategy: VersionMatch,
    /// Current worker version.
    pub worker: &'a str,
    /// Disposition of a mismatch.
    pub failure: Mismatch,
}

/// One worker subscription with its matching registration snapshot.
pub struct Admission<'a> {
    /// Use the same subscription for intake and reconnects.
    pub subscription: WorkerSubscription,
    registry: Registry<'a>,
    versions: Option<TaskVersions<'a>>,
    version_policy: VersionPolicy,
    reject_orchestrations: bool,
    pub(crate) limits: WorkerLimits,
    pub(crate) policy: WorkerPolicy,
}

/// A single settlement on the originating delivery's connection.
#[derive(Clone)]
pub enum Settlement {
    /// Abandon according to the original task kind and token.
    Abandon(WorkItem),
    /// A successful or failed activity.
    Activity(ActivityResponse),
    /// A successful or failed orchestration turn.
    Orchestration(OrchestratorResponse),
    /// The result of one entity batch.
    Entity(EntityBatchResult),
}

impl Settlement {
    /// Execute an admitted inline entity delivery. Failed validation and
    /// batch-level dispatch errors return the lease without a completion.
    ///
    /// # Errors
    /// Rejects a delivery that does not contain an entity request.
    pub fn execute_entity(mut item: WorkItem, registry: &EntityRegistry) -> Result<Self> {
        let token = item.completion_token.clone();
        let result = match item.request.as_mut() {
            Some(Request::EntityRequestV2(req)) => registry.execute_v2(std::mem::take(req), token),
            Some(Request::EntityRequest(req)) => registry.execute(std::mem::take(req), token),
            _ => bail!("expected an entity delivery"),
        };
        Ok(match result {
            Ok(response) => Self::Entity(response),
            Err(_) => Self::Abandon(item),
        })
    }

    fn bind_token(&mut self, token: String) {
        match self {
            Self::Activity(response) => response.completion_token = token,
            Self::Orchestration(response) => response.completion_token = token,
            Self::Entity(response) => response.completion_token = token,
            Self::Abandon(item) => item.completion_token = token,
        }
    }

    // Only the task kind and token are needed for an abandonment. Do not
    // retain or copy large histories through the retry schedule.
    fn discard_abandoned_input(&mut self) {
        if let Self::Abandon(item) = self {
            match item.request.as_mut() {
                Some(Request::OrchestratorRequest(req)) => *req = Default::default(),
                Some(Request::ActivityRequest(req)) => *req = Default::default(),
                Some(Request::EntityRequest(req)) => *req = Default::default(),
                Some(Request::EntityRequestV2(req)) => *req = Default::default(),
                _ => {}
            }
        }
    }
}

/// Final disposition of a delivery.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Outcome {
    /// The executor produced the response.
    Executed,
    /// An incompatible delivery was returned to the scheduler.
    Abandoned,
    /// The worker sent a permanent task failure before execution.
    Failed,
    /// The scheduler no longer recognizes the lease.
    Expired,
    /// A health ping requires no acknowledgement.
    Heartbeat,
}

/// History and settlement operations on a worker's current stream generation.
pub trait WorkerIo {
    /// Delay redelivery before abandoning a filtered task.
    fn wait(&mut self, delay: Duration) -> impl Future<Output = ()> {
        tokio::time::sleep(delay)
    }
    /// Restore required history before looking up a resumed task.
    ///
    /// # Errors
    /// Propagate an unsuccessful or incomplete stream.
    fn history(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> impl Future<Output = Result<OrchestratorRequest>>;
    /// Send a single acknowledgement.
    ///
    /// # Errors
    /// Preserve the scheduler status, including expired leases.
    fn settle(&mut self, settlement: Settlement) -> impl Future<Output = Result<()>>;
}

impl<I: WorkerIo> WorkerIo for &mut I {
    fn wait(&mut self, delay: Duration) -> impl Future<Output = ()> {
        (**self).wait(delay)
    }
    async fn history(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        (**self).history(request, limits, policy).await
    }
    async fn settle(&mut self, settlement: Settlement) -> Result<()> {
        (**self).settle(settlement).await
    }
}

/// Open and consume a single stream, preserving its lifetime until settlement.
pub trait WorkerIntake: WorkerIo {
    /// The live stream and its outstanding leases.
    type Stream;
    /// Perform Hello and open GetWorkItems with this subscription.
    ///
    /// # Errors
    /// Propagates handshake, authorization and stream setup errors.
    fn open(
        &mut self,
        worker_id: &str,
        request: GetWorkItemsRequest,
        policy: WorkerPolicy,
    ) -> impl Future<Output = Result<Self::Stream>>;
    /// Receive one delivery or clean end of stream.
    ///
    /// # Errors
    /// Propagates transport and silence errors.
    fn receive(
        stream: &mut Self::Stream,
        policy: WorkerPolicy,
    ) -> impl Future<Output = Result<Option<WorkItem>>>;
}

impl WorkerIntake for Client {
    type Stream = tonic::Streaming<WorkItem>;
    async fn open(
        &mut self,
        worker_id: &str,
        request: GetWorkItemsRequest,
        policy: WorkerPolicy,
    ) -> Result<Self::Stream> {
        self.open_worker_stream(worker_id, policy, request).await
    }
    async fn receive(stream: &mut Self::Stream, policy: WorkerPolicy) -> Result<Option<WorkItem>> {
        crate::worker::receive(policy, stream.message()).await
    }
}

impl WorkerIo for Client {
    async fn history(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        Ok(self
            .prepare_orchestrator_request(request, limits, policy)
            .await?)
    }
    async fn settle(&mut self, settlement: Settlement) -> Result<()> {
        match settlement {
            Settlement::Abandon(item) => self.abandon_received(item).await?,
            Settlement::Entity(body) => {
                self.rpc
                    .complete_entity_task(self.request(body).await?)
                    .await?;
            }
            Settlement::Activity(body) => {
                self.rpc
                    .complete_activity_task(self.request(body).await?)
                    .await?;
            }
            Settlement::Orchestration(body) => {
                self.rpc
                    .complete_orchestrator_task(self.request(body).await?)
                    .await?;
            }
        }
        Ok(())
    }
}

fn identity(events: &[HistoryEvent]) -> Option<(&str, &str)> {
    events
        .iter()
        .rev()
        .find_map(|e| match e.event_type.as_ref()? {
            Event::ExecutionStarted(s) => {
                Some((s.name.as_str(), s.version.as_deref().unwrap_or_default()))
            }
            Event::ExecutionRewound(r) => Some((
                r.name.as_deref().filter(|n| !n.is_empty())?,
                r.version.as_deref().unwrap_or_default(),
            )),
            _ => None,
        })
}

fn same_registration(left: &str, right: &str) -> bool {
    let lower = |c: char| c.to_lowercase().next().unwrap_or(c);
    left.chars().map(lower).eq(right.chars().map(lower))
}

// Versioned names cannot fall back to the wildcard for unknown versions.
fn registered(tasks: &[(&str, &str)], name: &str, version: &str) -> bool {
    let version = if version.trim().is_empty() {
        ""
    } else {
        version
    };
    for candidate in [name, "*"] {
        let mut legacy = false;
        let mut versioned = false;
        for &(key, v) in tasks {
            if !same_registration(key, candidate) {
                continue;
            }
            if same_registration(v, version) {
                return true;
            }
            legacy |= v.is_empty();
            versioned |= !v.is_empty();
        }
        if versioned {
            return false;
        }
        if legacy {
            return true;
        }
    }
    false
}

enum Decision {
    Execute,
    Reject(Duration),
    Fail(TaskFailureDetails),
}
pub(crate) const REDELIVERY: Duration = Duration::from_secs(1);

impl<'a> Admission<'a> {
    /// Validate the subscription before opening intake. An explicit executor
    /// version also supplies the automatic filter's worker version.
    ///
    /// # Errors
    /// Rejects invalid options, filters, limits and incompatible registrations.
    pub fn new(
        options: WorkerOptions,
        registry: Registry<'a>,
        versions: Option<TaskVersions<'a>>,
    ) -> Result<Self> {
        Self::prepare(options, registry, versions, |options| {
            options.prepare(registry)
        })
    }

    /// Prepare an admission policy that advertises external payload support.
    /// Use this codec in the executor callback after admission.
    ///
    /// # Errors
    /// Rejects disabled codecs and invalid subscriptions.
    pub fn with_payloads<S: PayloadPolicy + ?Sized>(
        options: WorkerOptions,
        registry: Registry<'a>,
        versions: Option<TaskVersions<'a>>,
        codec: &PayloadCodec<'_, S>,
    ) -> Result<Self> {
        Self::prepare(options, registry, versions, |options| {
            options.prepare_with_payloads(registry, codec)
        })
    }

    fn prepare(
        mut options: WorkerOptions,
        registry: Registry<'a>,
        versions: Option<TaskVersions<'a>>,
        prepare: impl FnOnce(WorkerOptions) -> Result<WorkerSubscription>,
    ) -> Result<Self> {
        if let Some(v) = versions {
            options.policy.strategy = v.strategy;
            options.policy.worker = v.worker.to_owned();
        }
        let reject_orchestrations = match &options.selection {
            Selection::Unrestricted => false,
            Selection::Explicit(filters) => filters.reject_orchestrations,
            Selection::Automatic => registry.project(&options.policy).reject_orchestrations,
        };
        let version_policy = options.policy.clone();
        let subscription = prepare(options)?;
        let policy = WorkerPolicy::new(
            subscription.hello.as_secs_f64(),
            subscription.idle.as_secs_f64(),
            0,
            subscription.reconnect.delay(1).as_secs_f64(),
            subscription.reconnect.delay(u32::MAX).as_secs_f64(),
        )?;
        Ok(Self {
            subscription,
            limits: WorkerLimits::default(),
            policy,
            registry,
            versions,
            version_policy,
            reject_orchestrations,
        })
    }

    /// Apply per-delivery history and completion limits.
    #[must_use]
    pub fn with_limits(mut self, limits: WorkerLimits) -> Self {
        self.limits = limits;
        self
    }

    fn filtered(&self) -> Decision {
        Decision::Reject(self.subscription.reconnect.delay(1))
    }

    fn task(&self, name: &str, version: &str, orchestration: bool) -> Decision {
        let (tasks, kind) = if orchestration {
            (self.registry.orchestrations, "OrchestratorTaskNotFound")
        } else {
            (self.registry.activities, "ActivityTaskNotFound")
        };
        if let Some(v) = self.versions {
            let order = compare_task_versions(version, v.worker);
            let compatible = match v.strategy {
                VersionMatch::Strict => order.is_eq(),
                VersionMatch::CurrentOrOlder => !order.is_gt(),
                VersionMatch::Any => true,
            };
            let exceptions = if orchestration {
                &self.version_policy.orchestrations
            } else {
                &self.version_policy.activities
            };
            let allowed =
                version.is_empty() && exceptions.contains(&crate::worker_options::lower(name));
            if !compatible && !allowed {
                return match v.failure {
                    Mismatch::Reject => Decision::Reject(REDELIVERY),
                    Mismatch::Fail => Decision::Fail(TaskFailureDetails {
                        error_type: "VersionMismatch".into(),
                        error_message: format!(
                            "task version {version:?} does not match worker version {:?}",
                            v.worker
                        ),
                        is_non_retriable: true,
                        ..Default::default()
                    }),
                };
            }
        }
        // Empty snapshots support externally supplied executors.
        if !tasks.is_empty() && !registered(tasks, name, version) {
            return Decision::Fail(TaskFailureDetails {
                error_type: kind.into(),
                error_message: format!("unregistered task {name:?} at version {version:?}"),
                is_non_retriable: true,
                ..Default::default()
            });
        }
        Decision::Execute
    }

    async fn inspect(&self, io: &mut impl WorkerIo, request: &mut Request) -> Result<Decision> {
        let routing = &self.subscription.routing;
        let entity = |id: &str| {
            if id
                .parse::<EntityId>()
                .is_ok_and(|id| routing.entity(id.name()))
            {
                Decision::Execute
            } else {
                self.filtered()
            }
        };
        let decision = match request {
            Request::OrchestratorRequest(req) => {
                let filtered = |events: &[HistoryEvent]| {
                    identity(events).is_some_and(|(name, v)| !routing.orchestration(name, v))
                };
                if self.reject_orchestrations || filtered(&req.new_events) {
                    return Ok(self.filtered());
                }
                if req.requires_history_streaming {
                    let original = std::mem::take(req);
                    match io.history(original, self.limits, self.policy).await {
                        Ok(restored) => *req = restored,
                        Err(error) => {
                            eprintln!("orchestration history failed; abandoning the item");
                            let delay = if error
                                .downcast_ref::<StreamError>()
                                .is_some_and(StreamError::is_history_limit)
                            {
                                self.subscription.retry.delay(u32::MAX)
                            } else {
                                Duration::ZERO
                            };
                            return Ok(Decision::Reject(delay));
                        }
                    }
                }
                let task = identity(&req.new_events).or_else(|| identity(&req.past_events));
                if task.is_some_and(|(n, v)| !routing.orchestration(n, v)) {
                    return Ok(self.filtered());
                }
                if req.entity_parameters.as_ref().is_some_and(|p| {
                    p.entity_message_reorder_window != Some(prost_types::Duration::default())
                }) {
                    Decision::Reject(REDELIVERY)
                } else if let Some((name, version)) = task {
                    self.task(name, version, true)
                } else {
                    Decision::Execute
                }
            }
            Request::ActivityRequest(req) => {
                let version = req.version.as_deref().unwrap_or_default();
                if !routing.activity(&req.name, version) {
                    self.filtered()
                } else {
                    self.task(&req.name, version, false)
                }
            }
            Request::EntityRequestV2(req) => entity(&req.instance_id),
            Request::EntityRequest(req) => entity(&req.instance_id),
            Request::HealthPing(_) => Decision::Execute,
        };
        Ok(decision)
    }

    /// Consume a single stream serially. Stop via the paired worker handle
    /// or return false from the observer after a completed settlement.
    ///
    /// A fault of one item never ends the run. A panic of the executor and a
    /// [crate::DeterministicMismatch] fail the item. After any other executor
    /// error the worker waits one second and abandons the item.
    ///
    /// # Errors
    /// Propagates handshake, receive, malformed delivery and acknowledgement errors.
    pub async fn run<I: WorkerIntake>(
        &self,
        io: &mut I,
        worker_id: &str,
        run: WorkerRun,
        mut execute: impl AsyncFnMut(WorkItem) -> Result<Settlement>,
        mut keep_running: impl FnMut(Outcome) -> bool,
    ) -> Result<()> {
        run.run(
            io,
            async |io| {
                io.open(worker_id, self.subscription.request(), self.policy)
                    .await
                    .context("worker Hello or GetWorkItems failed")
            },
            async |stream| I::receive(stream, self.policy).await,
            async |io, item| {
                let Some(item) = item else { return Ok(false) };
                let outcome = if matches!(item.request, Some(Request::HealthPing(_))) {
                    Outcome::Heartbeat
                } else {
                    let execute = &mut execute;
                    crate::session_recovery::deliver(self, None, &mut *io, item, |item| {
                        execute(item)
                    })
                    .await?
                };
                Ok(keep_running(outcome))
            },
            async |io, item| {
                if let Some(item) = item
                    && !matches!(item.request, Some(Request::HealthPing(_)))
                {
                    io.settle(Settlement::Abandon(item)).await?;
                }
                Ok(())
            },
        )
        .await
    }

    /// Check local metadata before hydration. The executor owns payload
    /// handling and returns one response for an admitted delivery. The worker
    /// assigns the original lease token to the response.
    ///
    /// # Errors
    /// Propagates malformed deliveries, executor errors and failed settlements.
    /// A missing lease ends processing without a second acknowledgement.
    pub async fn dispatch(
        &self,
        io: &mut impl WorkerIo,
        mut item: WorkItem,
        execute: impl AsyncFnOnce(WorkItem) -> Result<Settlement>,
    ) -> Result<Outcome> {
        let request = item.request.as_mut().context("missing work item request")?;
        if matches!(request, Request::HealthPing(_)) {
            return Ok(Outcome::Heartbeat);
        }
        ensure!(
            !item.completion_token.is_empty(),
            "missing completion token"
        );
        let (mut reply, outcome) = match self.inspect(io, request).await? {
            Decision::Reject(delay) => {
                if !delay.is_zero() {
                    io.wait(delay).await;
                }
                (Settlement::Abandon(item), Outcome::Abandoned)
            }
            Decision::Fail(details) => match failure(&item, details, self.limits)? {
                (reply, 0) => (reply, Outcome::Failed),
                // Ending the instance would leave these entities locked for good.
                (_, held) => {
                    eprintln!("cannot release {held} entity locks of a rejected orchestration");
                    io.wait(REDELIVERY).await;
                    (Settlement::Abandon(item), Outcome::Abandoned)
                }
            },
            Decision::Execute => {
                let token = item.completion_token.clone();
                let mut response = execute(item).await?;
                response.bind_token(token);
                let outcome = if matches!(response, Settlement::Abandon(_)) {
                    Outcome::Abandoned
                } else {
                    Outcome::Executed
                };
                (response, outcome)
            }
        };
        reply.discard_abandoned_input();
        let settled = self
            .subscription
            .settle_on(io, "settle work item", reply)
            .await;
        match settled {
            Ok(()) => Ok(outcome),
            Err(error) if lease_expired(&error) => Ok(Outcome::Expired),
            Err(error) => Err(error),
        }
    }
}

/// The permanent failure, and the number of known entity locks it cannot release.
fn failure(
    item: &WorkItem,
    details: TaskFailureDetails,
    limits: WorkerLimits,
) -> Result<(Settlement, usize)> {
    let completion_token = item.completion_token.clone();
    Ok(match item.request.as_ref().context("missing request")? {
        Request::ActivityRequest(req) => {
            let instance = req.orchestration_instance.as_ref();
            let reply = ActivityResponse {
                instance_id: instance
                    .context("missing activity instance")?
                    .instance_id
                    .clone(),
                completion_token,
                task_id: req.task_id,
                failure_details: Some(details),
                ..Default::default()
            };
            (Settlement::Activity(reply), 0)
        }
        Request::OrchestratorRequest(req) => {
            let reply = OrchestratorResponse {
                instance_id: req.instance_id.clone(),
                completion_token,
                orchestration_trace_context: req.orchestration_trace_context.clone(),
                ..Default::default()
            };
            let failed =
                fail_completion(reply, details, limits.completion_bytes(), held_locks(req))?;
            (
                Settlement::Orchestration(failed.response),
                failed.dropped_unlocks,
            )
        }
        _ => bail!("expected an orchestration or activity"),
    })
}

/// Connection recovery and settlement have different rules for missing leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryScope {
    /// Reopen a worker stream.
    Intake,
    /// Resend a completion or abandonment.
    Settlement,
}

pub(crate) fn retryable_status(status: &Status, scope: RetryScope) -> bool {
    match status.code() {
        Code::NotFound => scope == RetryScope::Intake,
        Code::PermissionDenied | Code::Unauthenticated => true,
        Code::Cancelled
            if scope == RetryScope::Intake
                && status.message().contains("client connection is closing") =>
        {
            false
        }
        Code::ResourceExhausted
            if status
                .message()
                .contains("received message larger than max")
                || status
                    .message()
                    .contains("trying to send message larger than max") =>
        {
            false
        }
        _ => retryable_wait_rpc_error(status),
    }
}

/// Local history limits and malformed requests cannot be fixed by reconnecting.
#[must_use]
pub fn transient_worker_error(error: &StreamError, scope: RetryScope) -> bool {
    match error {
        StreamError::Rpc(status) => retryable_status(status, scope),
        StreamError::Silent => scope == RetryScope::Intake,
        _ => false,
    }
}

/// In the default worker mode a missing completion token means ownership ended.
#[must_use]
pub fn lease_expired(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Status>()
        .is_some_and(|s| s.code() == Code::NotFound)
}

impl WorkerSubscription {
    /// Run a bounded worker RPC with deterministic backoff. The operation must
    /// retain its original delivery token across all attempts.
    ///
    /// # Errors
    /// Preserves the last status on a permanent failure or exhausted budget.
    pub async fn retry_settlement<T>(
        &self,
        operation: &str,
        mut send: impl AsyncFnMut() -> Result<T>,
        mut wait: impl AsyncFnMut(Duration),
    ) -> Result<T> {
        let mut delays = self.retry;
        delays.reset();
        for attempt in 1..=self.retry_attempts {
            let result = tokio::time::timeout(self.rpc, send()).await;
            if let Some(value) = self.check_attempt(operation, attempt, result)? {
                return Ok(value);
            }
            wait(delays.next_delay()).await;
        }
        bail!("worker retry budget must be positive")
    }

    // Keep the mutable transport inside this future. A lending async closure
    // over the transport cannot cross the spawned worker task's Send boundary.
    pub(crate) async fn settle_on(
        &self,
        io: &mut impl WorkerIo,
        operation: &str,
        reply: Settlement,
    ) -> Result<()> {
        let mut delays = self.retry;
        delays.reset();
        for attempt in 1..=self.retry_attempts {
            let result = tokio::time::timeout(self.rpc, io.settle(reply.clone())).await;
            if self.check_attempt(operation, attempt, result)?.is_some() {
                return Ok(());
            }
            io.wait(delays.next_delay()).await;
        }
        bail!("worker retry budget must be positive")
    }

    fn check_attempt<T>(
        &self,
        operation: &str,
        attempt: u64,
        result: Result<Result<T>, tokio::time::error::Elapsed>,
    ) -> Result<Option<T>> {
        let error = match result {
            Ok(Ok(value)) => return Ok(Some(value)),
            Ok(Err(status)) => status,
            Err(_) => Status::deadline_exceeded("worker RPC timed out").into(),
        };
        if !error
            .downcast_ref::<Status>()
            .is_some_and(|status| retryable_status(status, RetryScope::Settlement))
        {
            return Err(error.context(format!("{operation} failed with a non-retryable error")));
        }
        if attempt == self.retry_attempts {
            return Err(error.context(format!("{operation} failed after {attempt} attempts")));
        }
        Ok(None)
    }
}

/// An independently opened tonic transport. Clones share connection identity.
#[derive(Clone)]
pub struct WorkerChannel(Arc<Channel>, tonic::codegen::http::Uri);

impl WorkerChannel {
    /// Open on first use. Call inside a Tokio runtime.
    #[must_use]
    pub fn lazy(endpoint: &Endpoint) -> Self {
        Self(Arc::new(endpoint.connect_lazy()), endpoint.uri().clone())
    }
    /// Dial before making this transport available to the worker.
    ///
    /// # Errors
    /// Propagates endpoint connection errors.
    pub async fn connect(endpoint: &Endpoint) -> Result<Self> {
        Ok(Self(
            Arc::new(endpoint.connect().await?),
            endpoint.uri().clone(),
        ))
    }
    /// Clone a tonic handle for a generated sidecar client.
    #[must_use]
    pub fn channel(&self) -> Channel {
        self.0.as_ref().clone()
    }
    /// Test connection identity independently of endpoint equality.
    #[must_use]
    pub fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// A separate intake channel and a bounded rotation for settlement RPCs.
/// Dropping a partial allocation releases only the handles acquired by the pool.
pub struct CompletionChannels {
    intake: WorkerChannel,
    completions: Vec<WorkerChannel>,
    cursor: usize,
}

impl CompletionChannels {
    pub(crate) fn scoped_to(&self, endpoint: &Endpoint) -> bool {
        std::iter::once(&self.intake)
            .chain(&self.completions)
            .all(|channel| &channel.1 == endpoint.uri())
    }

    fn budget(count: i32) -> Result<usize> {
        ensure!(
            (1..=8).contains(&count),
            "completion connections must be between 1 and 8"
        );
        Ok(usize::try_from(count)?)
    }
    fn add(&mut self, channel: WorkerChannel) -> Result<()> {
        ensure!(
            !self.intake.same_connection(&channel),
            "completion channel must be separate from intake"
        );
        ensure!(
            !self.completions.iter().any(|c| c.same_connection(&channel)),
            "completion channels must be distinct"
        );
        self.completions.push(channel);
        Ok(())
    }

    /// Snapshot caller-owned handles without opening any connections.
    ///
    /// # Errors
    /// Rejects missing or shared handles, invalid counts and budget mismatches.
    pub fn borrowed(
        intake: &WorkerChannel,
        channels: &[Option<&WorkerChannel>],
        budget: Option<i32>,
    ) -> Result<Self> {
        ensure!(
            !channels.is_empty() || budget.is_none(),
            "completion budgets require separate connections"
        );
        let count = i32::try_from(channels.len())?;
        Self::budget(count)?;
        ensure!(
            budget.is_none_or(|b| b == count),
            "completion budget must match borrowed transports"
        );
        let mut pool = Self {
            intake: intake.clone(),
            completions: Vec::with_capacity(channels.len()),
            cursor: 0,
        };
        for channel in channels {
            pool.add(channel.context("completion channel is nil")?.clone())?;
        }
        Ok(pool)
    }

    /// Allocate intake first and then the requested number of independent
    /// completion connections. Reject caller-supplied channels before dialing.
    ///
    /// # Errors
    /// Rejects mixed ownership, invalid budgets, aliases and failed connections.
    pub async fn from_factory(
        budget: i32,
        borrowed: &[&WorkerChannel],
        mut open: impl AsyncFnMut() -> Result<WorkerChannel>,
    ) -> Result<Self> {
        ensure!(
            borrowed.is_empty(),
            "owning worker factories cannot use borrowed transports"
        );
        let count = Self::budget(budget)?;
        let mut pool = Self {
            intake: open().await?,
            completions: Vec::with_capacity(count),
            cursor: 0,
        };
        for _ in 0..count {
            pool.add(open().await?)?;
        }
        Ok(pool)
    }

    /// Use for Hello, intake, history and all non-settlement operations.
    #[must_use]
    pub fn intake(&self) -> &WorkerChannel {
        &self.intake
    }
    /// Select the next completion or abandonment channel.
    pub fn next_completion(&mut self) -> &WorkerChannel {
        let selected = &self.completions[self.cursor];
        self.cursor = (self.cursor + 1) % self.completions.len();
        selected
    }
}

/// A factory's external lease on a channel, such as a connection-pool slot.
/// Plain tonic handles without external ownership use [CompletionChannels::from_factory].
pub trait ChannelOwner: Send + Sync {
    /// Return the lease to its provider.
    ///
    /// # Errors
    /// Reports any failure while releasing the resource.
    fn close(&self) -> Result<()>;
}

/// A factory may have reserved a resource even if dialing subsequently failed.
/// Ownership is explicit and never inferred from the channel.
pub struct ChannelAllocation {
    /// The dial result. A missing connection is a factory error.
    pub channel: Result<Option<WorkerChannel>>,
    /// The resource to release even when the dial result is an error.
    pub owner: Option<Arc<dyn ChannelOwner>>,
}

/// A generation of channels acquired from an external pool. Dropping it
/// rolls back pending allocations or closes a drained generation.
#[derive(Default)]
pub struct OwnedChannels {
    pool: Option<CompletionChannels>,
    owners: Vec<Arc<dyn ChannelOwner>>,
    close_error: Option<anyhow::Error>,
}

impl OwnedChannels {
    /// Acquire intake and the requested completion channels in order.
    /// Each successful dial needs its own transport and lease.
    ///
    /// # Errors
    /// On any failed acquisition the partial group releases all distinct
    /// owners, including one supplied by the failing call.
    pub async fn acquire(
        budget: i32,
        factory: impl AsyncFnMut() -> ChannelAllocation,
    ) -> Result<Self> {
        Self::acquire_until(budget, factory, std::future::pending()).await
    }

    /// Cancel in-flight allocation when the owner stops. The factory must
    /// release any resources it has not yet returned when its future drops.
    ///
    /// # Errors
    /// Propagates [Self::acquire] errors or a cancelled status. A lease
    /// returned during cancellation is included in rollback.
    pub async fn acquire_until(
        budget: i32,
        mut factory: impl AsyncFnMut() -> ChannelAllocation,
        cancelled: impl Future<Output = ()>,
    ) -> Result<Self> {
        tokio::pin!(cancelled);
        let count = CompletionChannels::budget(budget)?;
        let mut group = Self::default();
        for _ in 0..=count {
            let ChannelAllocation { channel, owner } = tokio::select! {
                biased;
                _ =&mut cancelled=>return Err(Status::cancelled("worker connection allocation cancelled").into()),
                allocated=factory()=>allocated,
            };
            let duplicate = owner
                .as_ref()
                .is_some_and(|owner| group.owners.iter().any(|old| Arc::ptr_eq(old, owner)));
            let owned = owner.is_some();
            if let Some(owner) = owner
                && !duplicate
            {
                group.owners.push(owner);
            }
            let channel =
                channel?.context("gRPC worker connection factory returned a nil connection")?;
            ensure!(
                owned,
                "owned worker connections require a factory that returns a closer for every connection"
            );
            // The factory can have observed shutdown in the same poll.
            tokio::select! {
                biased;
                _ =&mut cancelled=>return Err(Status::cancelled("worker connection allocation cancelled").into()),
                ()=std::future::ready(())=>{}
            }
            if let Some(pool) = &mut group.pool {
                pool.add(channel)?;
            } else {
                group.pool = Some(CompletionChannels {
                    intake: channel,
                    completions: Vec::with_capacity(count),
                    cursor: 0,
                });
            }
            ensure!(
                !duplicate,
                "owning worker factories must return distinct ownership closers"
            );
        }
        Ok(group)
    }

    /// Access the generation until it is closed.
    pub fn channels(&mut self) -> Option<&mut CompletionChannels> {
        self.pool.as_mut()
    }

    /// Release every distinct lease in reverse order after the stream drains.
    ///
    /// # Errors
    /// Returns the first close failure on every subsequent call.
    pub fn close(&mut self) -> Result<(), &anyhow::Error> {
        self.pool = None;
        for owner in self.owners.drain(..).rev() {
            if let Err(error) = owner.close() {
                self.close_error.get_or_insert(error);
            }
        }
        self.close_error.as_ref().map_or(Ok(()), Err)
    }
}

impl Drop for OwnedChannels {
    fn drop(&mut self) {
        let _ = self.close();
    }
}
