//! Bounded, concurrent intake for one Durable Task worker subscription.
//! Adapted from Microsoft durabletask-go client/grpc_worker{,_processor}.go (Apache-2.0).
//!
//! Keep one [WorkerSessions] per hub and subscription. Call [WorkerSessions::begin]
//! for each connection. Supply the same generation's completion transports to
//! [Job::dispatch]. A job owns its slot through the last acknowledgement.
//! Only the owner decides when to reconnect. Never move a pending job to a new hub.

use crate::{
    ClientError, HistoryQuery, HistorySnapshot, OrchestrationQuery,
    payload::{AsyncPayloadStore, PayloadCodec},
    resilience::WorkerPolicy,
    streamed_history::HistoryStream,
    wire::{
        GetInstanceRequest, GetInstanceResponse, HistoryEvent, OrchestrationState,
        QueryInstancesRequest, QueryInstancesResponse, StreamInstanceHistoryRequest, WorkItem,
        work_item::Request,
    },
    worker_completion::{Lease, Settlement},
    worker_drain::{WorkerExit, WorkerHandle, WorkerRun, worker_run},
    worker_filters::{
        Admission, CompletionChannels, Outcome, Settlement as Rpc, TaskVersions, WorkerChannel,
        WorkerIntake, WorkerIo, lease_expired,
    },
    worker_options::{Backoff, Registry, WorkerOptions, WorkerSubscription},
};
use anyhow::{Context as _, Result, anyhow, ensure};
use std::{
    collections::VecDeque,
    future::pending,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tonic::{Status, transport::Endpoint};

/// Generic executor defaults. Explicit worker options take precedence.
pub enum ExecutorOption<'a> {
    Timer(i64),
    Versions(TaskVersions<'a>),
}

/// Merge optional executor settings before preparing the worker's routing policy.
///
/// # Errors
/// Rejects absent options, invalid durations or inconsistent registrations.
pub fn admission<'a>(
    mut options: WorkerOptions,
    registry: Registry<'a>,
    worker: Option<TaskVersions<'a>>,
    defaults: impl IntoIterator<Item = Option<ExecutorOption<'a>>>,
) -> Result<Admission<'a>> {
    let mut versions = None;
    let mut timer = None;
    for option in defaults {
        match option.context("task executor option cannot be nil")? {
            ExecutorOption::Timer(value) => {
                ensure!(value >= 0, "negative timer interval");
                timer = Some(value);
            }
            ExecutorOption::Versions(value) => versions = Some(value),
        }
    }
    options.timer_ns = options.timer_ns.or(timer);
    Admission::new(options, registry, worker.or(versions))
}

/// Validate host inputs before any transport allocation.
pub struct SessionPlan<'a>(Admission<'a>);

/// One admission policy, subscription and endpoint-checked channel group.
pub struct BoundWorker<'a> {
    admission: Arc<Admission<'a>>,
    sessions: WorkerSessions,
    channels: CompletionChannels,
}
impl<'a> BoundWorker<'a> {
    /// Drive a stream on the intake channel. Assign a completion channel to
    /// each admitted job, including jobs rejected while draining. The caller
    /// supplies the channel adapters and decides when to reconnect.
    ///
    /// # Errors
    /// Returns generation open, receive, protocol and task errors.
    pub async fn drive<S, F>(
        &mut self,
        open: impl AsyncFnOnce(WorkerChannel) -> Result<S>,
        receive: impl AsyncFnMut(&mut S) -> Result<Option<WorkItem>>,
        mut start: impl FnMut(Job, WorkerChannel, Arc<Admission<'a>>) -> F,
        cancel: impl Future<Output = ()>,
    ) -> Result<SessionReport>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let (run, _handle) = self.sessions.begin();
        let intake = self.channels.intake().clone();
        run.drive(
            open(intake),
            receive,
            |job| {
                start(
                    job,
                    self.channels.next_completion().clone(),
                    self.admission.clone(),
                )
            },
            cancel,
        )
        .await
    }
}
impl<'a> SessionPlan<'a> {
    /// # Errors
    /// Returns missing registry, invalid option and registration errors.
    pub fn new(
        options: WorkerOptions,
        registry: Option<Registry<'a>>,
        worker: Option<TaskVersions<'a>>,
        defaults: impl IntoIterator<Item = Option<ExecutorOption<'a>>>,
    ) -> Result<Self> {
        Ok(Self(admission(
            options,
            registry.context("task registry is required")?,
            worker,
            defaults,
        )?))
    }
    /// Reuse an admission policy, including one prepared with payload storage.
    #[must_use]
    pub fn prepared(admission: Admission<'a>) -> Self {
        Self(admission)
    }

    fn bind(self, endpoint: &Endpoint, channels: CompletionChannels) -> Result<BoundWorker<'a>> {
        ensure!(
            channels.scoped_to(endpoint),
            "connection group endpoint mismatch"
        );
        Ok(BoundWorker {
            sessions: WorkerSessions::new(self.0.subscription.clone()),
            admission: Arc::new(self.0),
            channels,
        })
    }
    /// Snapshot the caller's independent channels without connecting.
    ///
    /// # Errors
    /// Rejects missing, aliased, cross-endpoint and incorrectly sized groups.
    pub fn borrowed(
        self,
        endpoint: &Endpoint,
        intake: Option<&WorkerChannel>,
        channels: &[Option<WorkerChannel>],
        budget: Option<i32>,
    ) -> Result<BoundWorker<'a>> {
        let intake = intake.context("gRPC connection is required")?;
        ensure!(channels.len() <= 8, "too many completion channels");
        let handles = channels.iter().map(Option::as_ref).collect::<Vec<_>>();
        self.bind(
            endpoint,
            CompletionChannels::borrowed(intake, &handles, budget)?,
        )
    }
    /// Allocate one intake and the requested number of completion channels.
    ///
    /// # Errors
    /// Rejects missing factories, invalid budgets and channel aliases.
    pub async fn with_factory(
        self,
        endpoint: &Endpoint,
        budget: i32,
        open: Option<impl AsyncFnMut() -> Result<WorkerChannel>>,
    ) -> Result<BoundWorker<'a>> {
        let open = open.context("connection factory is required")?;
        self.bind(
            endpoint,
            CompletionChannels::from_factory(budget, &[], open).await?,
        )
    }
}

/// An admitted request or a registered lease rejected at shutdown.
#[must_use]
pub enum Job {
    Execute(Box<WorkItem>),
    Abandon(Lease),
}
impl Job {
    /// Route through the SDK's admission, hydration and acknowledgement machinery.
    /// Use a completion client for the same hub and stream generation as intake.
    ///
    /// # Errors
    /// Returns unconfirmed settlement, preparation and executor errors.
    pub async fn dispatch(
        self,
        admission: &Admission<'_>,
        io: &mut impl WorkerIo,
        execute: impl AsyncFnOnce(WorkItem) -> Result<Rpc>,
    ) -> Result<Settlement> {
        match self {
            Self::Abandon(lease) => match admission
                .subscription
                .settle_on(io, "abandon worker task", lease.release())
                .await
            {
                Ok(()) => Ok(Settlement::Abandoned(anyhow!("worker intake stopped"))),
                Err(error) if lease_expired(&error) => Ok(Settlement::Lost),
                Err(error) => Err(error.context("worker abandonment unconfirmed")),
            },
            Self::Execute(item) => match admission.dispatch(io, *item, execute).await? {
                Outcome::Executed | Outcome::Failed => Ok(Settlement::Completed),
                Outcome::Abandoned => {
                    Ok(Settlement::Abandoned(anyhow!("worker rejected delivery")))
                }
                Outcome::Expired => Ok(Settlement::Lost),
                Outcome::Heartbeat => anyhow::bail!("heartbeat reached the executor"),
            },
        }
    }
}

/// Confirmed operations and leases discarded after stream retirement.
#[derive(Default, Debug)]
pub struct SessionReport {
    pub completed: usize,
    pub abandoned: usize,
    pub lost: usize,
    pub discarded: usize,
    pub unconfirmed: usize,
    pub first_error: Option<anyhow::Error>,
    /// Requested only for opt-in settlement recovery. The caller owns reconnect.
    pub reconnect_after: Option<Duration>,
}

/// Holds the independent settlement failure schedule across stream generations.
pub struct WorkerSessions {
    subscription: WorkerSubscription,
    recover: bool,
    backoff: Backoff,
}
impl WorkerSessions {
    #[must_use]
    pub fn new(subscription: WorkerSubscription) -> Self {
        Self {
            backoff: subscription.reconnect,
            subscription,
            recover: false,
        }
    }
    /// Opt into retirement after unconfirmed settlement. Lost leases never trigger it.
    #[must_use]
    pub fn recover_unconfirmed(mut self, enabled: bool) -> Self {
        self.recover = enabled;
        self
    }
    /// Each generation owns a fresh stop signal and fresh queues.
    pub fn begin(&mut self) -> (Generation<'_>, WorkerHandle) {
        let (run, handle) = worker_run();
        let (recovery, _) = watch::channel(false);
        (
            Generation {
                sessions: self,
                run,
                control: handle.clone(),
                expiry: watch::channel(false).0,
                recovery,
            },
            handle,
        )
    }
}

struct Lane {
    limit: usize,
    running: usize,
    waiting: VecDeque<WorkItem>,
}
impl Lane {
    fn new(limit: i32) -> Self {
        Self {
            limit: limit as usize,
            running: 0,
            waiting: VecDeque::new(),
        }
    }
}
struct Pool {
    lanes: [Lane; 3],
    tasks: JoinSet<(usize, Result<Settlement>, Instant)>,
    report: SessionReport,
    deadline: Option<Instant>,
}
impl Pool {
    fn new(subscription: &WorkerSubscription) -> Self {
        let r = subscription.request();
        Self {
            lanes: [
                r.max_concurrent_activity_work_items,
                r.max_concurrent_orchestration_work_items,
                r.max_concurrent_entity_work_items,
            ]
            .map(Lane::new),
            tasks: JoinSet::new(),
            report: SessionReport::default(),
            deadline: None,
        }
    }
    fn register(&mut self, item: WorkItem) -> Result<()> {
        let lane = match item.request.as_ref().context("missing work item request")? {
            Request::ActivityRequest(_) => 0,
            Request::OrchestratorRequest(_) => 1,
            Request::EntityRequest(_) | Request::EntityRequestV2(_) => 2,
            Request::HealthPing(_) => return Ok(()),
        };
        ensure!(
            !item.completion_token.is_empty(),
            "missing completion token"
        );
        self.lanes[lane].waiting.push_back(item);
        Ok(())
    }
    // One read may already have transferred ownership when a kind is full.
    fn blocked(&self) -> bool {
        self.lanes.iter().any(|q| q.waiting.len() > q.limit)
    }
    fn discard(&mut self) {
        for lane in &mut self.lanes {
            self.report.discarded += lane.waiting.len();
            lane.waiting.clear();
        }
    }
    fn launch<F>(&mut self, run: &WorkerRun, stopping: bool, start: &mut impl FnMut(Job) -> F)
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let intake = run.intake();
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            while (stopping || lane.running < lane.limit) && !lane.waiting.is_empty() {
                let item = lane.waiting.pop_front().expect("nonempty lane");
                lane.running += 1;
                // This check is the admission point, after reservation, before
                // starting any user code. Cancellation never interrupts settlement.
                let job = if stopping || intake.stopped() {
                    let token = item.completion_token;
                    Job::Abandon(match index {
                        0 => Lease::Activity(token),
                        1 => Lease::Orchestration(token),
                        _ => Lease::Entity(token),
                    })
                } else {
                    Job::Execute(Box::new(item))
                };
                let task = catch_unwind(AssertUnwindSafe(|| start(job)))
                    .map_err(|_| anyhow!("worker dispatch panicked before settlement"));
                self.tasks.spawn(async move {
                    (
                        index,
                        match task {
                            Ok(callback) => callback.await,
                            Err(error) => Err(error),
                        },
                        Instant::now(),
                    )
                });
            }
        }
    }
    fn record(
        &mut self,
        index: usize,
        result: Result<Settlement>,
        sessions: &mut WorkerSessions,
        recovery: Option<(&watch::Sender<bool>, Instant)>,
    ) {
        self.lanes[index].running -= 1;
        let confirmed = match result {
            Ok(Settlement::Completed) => {
                self.report.completed += 1;
                true
            }
            Ok(Settlement::Abandoned(_)) => {
                self.report.abandoned += 1;
                true
            }
            Ok(Settlement::Lost) => {
                self.report.lost += 1;
                false
            }
            Err(error) => {
                self.report.unconfirmed += 1;
                self.report.first_error.get_or_insert(error);
                if sessions.recover
                    && let Some((signal, failed_at)) = recovery
                {
                    let deadline = failed_at + Duration::from_secs(30);
                    if let Some(previous) = self.deadline {
                        self.deadline = Some(previous.min(deadline));
                        return;
                    }
                    self.deadline = Some(deadline);
                    self.report.reconnect_after = Some(sessions.backoff.next_delay());
                    self.discard();
                    signal.send_replace(true);
                }
                false
            }
        };
        if confirmed && recovery.is_some() {
            sessions.backoff.reset();
        }
    }
}

enum End {
    Stop,
    Retired,
    Recovery,
}

/// A bounded shutdown request for one generation. Dropping a waiter alone
/// never interrupts a settlement. Expiry explicitly cancels all remaining jobs.
#[derive(Clone)]
pub struct ShutdownControl {
    handle: WorkerHandle,
    expiry: watch::Sender<bool>,
}
impl ShutdownControl {
    /// Request graceful stop, with a caller-owned deadline signal. After expiry
    /// continue awaiting the generation owner to observe the final report.
    ///
    /// # Errors
    /// Returns DeadlineExceeded when the deadline wins before drain completion.
    pub async fn shutdown_until(&self, deadline: impl Future<Output = ()>) -> Result<WorkerExit> {
        self.handle.stop();
        tokio::select! {
            biased;
            exit=self.handle.wait()=>Ok(exit),
            ()=deadline=>{
                self.expiry.send_replace(true);
                Err(ClientError::DeadlineExceeded.into())
            }
        }
    }
}

/// One stream. Keep the owner future alive while requesting graceful shutdown.
pub struct Generation<'a> {
    sessions: &'a mut WorkerSessions,
    run: WorkerRun,
    control: WorkerHandle,
    expiry: watch::Sender<bool>,
    recovery: watch::Sender<bool>,
}
impl Generation<'_> {
    /// A generation-local control for callers that must bound shutdown.
    #[must_use]
    pub fn shutdown_control(&self) -> ShutdownControl {
        ShutdownControl {
            handle: self.control.clone(),
            expiry: self.expiry.clone(),
        }
    }

    /// Sticky observation of this generation's first settlement failure that requested recovery.
    pub fn recovery_started(&self) -> watch::Receiver<bool> {
        self.recovery.subscribe()
    }

    /// Open Hello and GetWorkItems through the SDK's existing intake implementation.
    ///
    /// # Errors
    /// Propagates configuration, open, read, task and protocol errors.
    pub async fn run_on<I: WorkerIntake, F>(
        self,
        io: &mut I,
        worker_id: &str,
        start: impl FnMut(Job) -> F,
        cancel: impl Future<Output = ()>,
    ) -> Result<SessionReport>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let sub = &self.sessions.subscription;
        let policy = WorkerPolicy::new(
            sub.hello.as_secs_f64(),
            sub.idle.as_secs_f64(),
            0,
            sub.reconnect.delay(1).as_secs_f64(),
            sub.reconnect.delay(u32::MAX).as_secs_f64(),
        )?;
        let open = io.open(worker_id, sub.request(), policy);
        self.drive(
            open,
            async |stream: &mut I::Stream| I::receive(stream, policy).await,
            start,
            cancel,
        )
        .await
    }

    /// Drive one host-owned stream. The start callback admits work synchronously
    /// in FIFO order and returns an owned future that settles it exactly once.
    /// Open and receive must be cancellation-safe. All spawned tasks are joined.
    /// Use the returned report for unconfirmed settlements even with recovery off.
    ///
    /// # Errors
    /// Returns open, receive, invalid delivery and task join failures.
    pub async fn drive<S, F>(
        self,
        open: impl Future<Output = Result<S>>,
        mut receive: impl AsyncFnMut(&mut S) -> Result<Option<WorkItem>>,
        mut start: impl FnMut(Job) -> F,
        cancel: impl Future<Output = ()>,
    ) -> Result<SessionReport>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let Self {
            sessions,
            run,
            control,
            expiry,
            recovery,
        } = self;
        let mut pool = Pool::new(&sessions.subscription);
        let result = {
            let owner = async {
                let mut intake = run.intake();
                let mut stream = intake
                    .accept(open)
                    .await?
                    .context("worker stopped during open")?;
                ensure!(!intake.stopped(), "worker stopped during open");
                let end = consume(
                    &run,
                    sessions,
                    &recovery,
                    &mut pool,
                    &mut stream,
                    &mut receive,
                    &mut start,
                )
                .await;
                let retained = if matches!(&end, Ok(End::Stop)) {
                    pool.report.reconnect_after = None;
                    pool.launch(&run, true, &mut start);
                    Some(stream)
                } else {
                    pool.discard();
                    drop(stream);
                    if !matches!(&end, Ok(End::Recovery)) {
                        pool.report.reconnect_after = None;
                    }
                    None
                };
                let mut failure = end.err();
                let mut expired = expiry.subscribe();
                let mut forced = false;
                while !pool.tasks.is_empty() {
                    let outcome = tokio::select! {
                        biased;
                        outcome=pool.tasks.join_next()=>outcome.context("missing worker task")?,
                        Ok(_)=expired.wait_for(|requested|*requested),if !forced=>{
                            forced=true;
                            pool.tasks.abort_all();
                            continue;
                        }
                    };
                    match outcome {
                        Ok((index, result, _)) => pool.record(index, result, sessions, None),
                        Err(error) if forced && error.is_cancelled() => {
                            pool.report.unconfirmed += 1;
                            pool.report
                                .first_error
                                .get_or_insert_with(|| ClientError::DeadlineExceeded.into());
                        }
                        Err(error) => {
                            failure.get_or_insert(error.into());
                        }
                    }
                }
                drop(retained);
                match failure {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            };
            tokio::pin!(owner);
            tokio::select! {
                biased;
                ()=cancel=>{control.stop();owner.await}
                result=&mut owner=>result,
            }
        };
        if result.is_ok() && pool.report.unconfirmed > 0 {
            // The owner receives the detailed report. Stop observers must also
            // know that at least one settlement was not acknowledged.
            let _ = run.finish(Err(anyhow!("unconfirmed worker settlement")));
        } else {
            run.finish(result)?;
        }
        Ok(pool.report)
    }
}

async fn consume<S, F>(
    run: &WorkerRun,
    sessions: &mut WorkerSessions,
    recovery: &watch::Sender<bool>,
    pool: &mut Pool,
    stream: &mut S,
    receive: &mut impl AsyncFnMut(&mut S) -> Result<Option<WorkItem>>,
    start: &mut impl FnMut(Job) -> F,
) -> Result<End>
where
    F: Future<Output = Result<Settlement>> + Send + 'static,
{
    let mut stop = run.intake();
    let gate = run.intake();
    loop {
        if gate.stopped() {
            return Ok(End::Stop);
        }
        let blocked = pool.blocked();
        let read = async {
            if blocked {
                pending::<()>().await;
            }
            receive(stream).await
        };
        tokio::pin!(read);
        // Retain the same receive future across settlements. Otherwise every
        // completed handler would restart the stream silence budget.
        loop {
            if pool.deadline.is_some() && pool.tasks.is_empty() {
                return Ok(End::Recovery);
            }
            let deadline = pool.deadline;
            tokio::select! {
                biased;
                _=stop.accept(pending::<Result<()>>())=>return Ok(End::Stop),
                ()=async{if let Some(at)=deadline{tokio::time::sleep_until(at).await;}else{pending::<()>().await;}}=>return Ok(End::Recovery),
                joined=pool.tasks.join_next(),if !pool.tasks.is_empty()=>{
                    let (index,result,finished_at)=joined.context("missing session task")??;
                    pool.record(index,result,sessions,Some((recovery,finished_at)));
                    if pool.deadline.is_none(){pool.launch(run,false,start);}
                    if blocked && !pool.blocked(){break;}
                }
                incoming=&mut read=>{
                    let Some(item)=incoming? else{return Ok(End::Retired);};
                    if pool.deadline.is_none(){
                        pool.register(item)?;
                        pool.launch(run,false,start);
                    }else if !matches!(item.request,Some(Request::HealthPing(_))){
                        pool.report.discarded+=1;
                    }
                    break;
                }
            }
        }
    }
}

impl HistoryQuery {
    /// Read a retained snapshot and classify stream opening and terminal statuses.
    ///
    /// # Errors
    /// Propagates identity, budget and RPC failures with the original service status.
    pub async fn session_history<S: HistoryStream>(
        &self,
        id: &str,
        open: impl AsyncFnOnce(StreamInstanceHistoryRequest) -> Result<S>,
    ) -> Result<HistorySnapshot> {
        ensure!(!id.is_empty(), ClientError::InvalidArgument);
        self.read_retained_with(id, open)
            .await
            .map_err(|error| ClientError::service("GetOrchestrationHistory", error))
    }

    /// Visit decoded events as the SDK resolves history identity and payloads.
    /// A callback can itself fail with a Status. Keep it distinct from service errors.
    ///
    /// # Errors
    /// Rejects absent callbacks and missing IDs before opening a stream.
    /// Stops on the first service, decoding or visitor error.
    pub async fn visit_history<S: HistoryStream, P: AsyncPayloadStore>(
        &self,
        codec: &PayloadCodec<'_, P>,
        id: &str,
        open: impl AsyncFnOnce(StreamInstanceHistoryRequest) -> Result<S>,
        visit: Option<&mut dyn FnMut(HistoryEvent) -> Result<()>>,
    ) -> Result<()> {
        ensure!(!id.is_empty(), ClientError::InvalidArgument);
        let visit = visit.context(ClientError::InvalidArgument)?;
        let mut visitor_failed = false;
        let result = codec
            .stream_history_with(id, self, open, |event| {
                let result = visit(event);
                visitor_failed = result.is_err();
                result
            })
            .await;
        if visitor_failed {
            result
        } else {
            result.map_err(|error| ClientError::service("StreamOrchestrationHistory", error))
        }
    }
}

/// Page from a host language that allows null messages, including in repeated fields.
pub type NullablePage = Option<(Vec<Option<OrchestrationState>>, Option<String>)>;
impl OrchestrationQuery {
    /// Validate a host page before the SDK applies tags and cursor limits.
    ///
    /// # Errors
    /// Rejects null messages, invalid cursors and service failures.
    pub async fn execute_nullable(
        &self,
        mut send: impl AsyncFnMut(QueryInstancesRequest) -> Result<NullablePage>,
    ) -> Result<QueryInstancesResponse> {
        self.execute(async |request| {
            let (states, continuation_token) = send(request)
                .await?
                .context("query returned nil response")?;
            let orchestration_state = states
                .into_iter()
                .map(|state| state.context("orchestration state is nil"))
                .collect::<Result<Vec<_>>>()?;
            Ok(QueryInstancesResponse {
                orchestration_state,
                continuation_token,
            })
        })
        .await
    }
}

/// One long poll on the indicated scheduler method. The caller owns its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitFor {
    Start,
    Completion,
}
impl WaitFor {
    /// Perform one wait without a retry on a missing instance.
    ///
    /// # Errors
    /// Classifies service failures and rejects absent or unrelated states.
    pub async fn wait_with(
        self,
        id: &str,
        send: impl AsyncFnOnce(Self, GetInstanceRequest) -> Result<GetInstanceResponse, Status>,
    ) -> Result<OrchestrationState> {
        ensure!(!id.is_empty(), ClientError::InvalidArgument);
        let operation = match self {
            Self::Start => "WaitForInstanceStart",
            Self::Completion => "WaitForInstanceCompletion",
        };
        let response = send(
            self,
            GetInstanceRequest {
                instance_id: id.into(),
                get_inputs_and_outputs: true,
            },
        )
        .await
        .map_err(|s| ClientError::rpc(operation, s, None))?;
        ensure!(response.exists, ClientError::InstanceNotFound);
        let state = response
            .orchestration_state
            .context("missing orchestration state")?;
        ensure!(state.instance_id == id, "unexpected orchestration instance");
        Ok(state)
    }
}

/// Entity metadata with the original request's visibility attached.
pub struct EntityRead {
    metadata: crate::wire::EntityMetadata,
    included: bool,
}
impl EntityRead {
    /// Metadata with unsolicited state removed.
    pub fn metadata(&self) -> &crate::wire::EntityMetadata {
        &self.metadata
    }
    pub fn state_included(&self) -> bool {
        self.included
    }
    /// # Errors
    /// Rejects excluded state and JSON that cannot be decoded into the requested type.
    pub fn decode<'a, T: serde::Deserialize<'a>>(&'a self) -> Result<Option<T>> {
        ensure!(self.included, "entity state was not included");
        Ok(self
            .metadata
            .serialized_state
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?)
    }
}
impl crate::EntityId {
    /// Request entity state by default and retain the visibility decision.
    ///
    /// # Errors
    /// Rejects inconsistent identities and propagates service errors.
    pub async fn read_session(
        &self,
        exclude_state: Option<bool>,
        send: impl AsyncFnOnce(crate::wire::GetEntityRequest) -> Result<crate::wire::GetEntityResponse>,
    ) -> Result<Option<EntityRead>> {
        let included = !exclude_state.unwrap_or(false);
        let response = send(crate::wire::GetEntityRequest {
            instance_id: self.to_string(),
            include_state: included,
        })
        .await?;
        if !response.exists {
            return Ok(None);
        }
        let mut metadata = response.entity.context("missing entity metadata")?;
        ensure!(
            metadata.instance_id == self.to_string(),
            "unexpected entity instance"
        );
        if !included {
            metadata.serialized_state = None;
        }
        Ok(Some(EntityRead { metadata, included }))
    }
}

use crate::{
    Client, EntityId,
    schedules::{ScheduleBackend, ScheduleClient, ScheduleError},
    wire::OrchestrationStatus,
};
use std::{
    pin::Pin,
    sync::Mutex,
    task::{Context as TaskContext, Poll},
};
use tonic::{
    body::Body,
    codegen::{BoxFuture, Service, http},
};

/// A tonic service that shares a single settlement rotation across generated
/// client clones. Non-settlement RPCs use the intake channel.
#[derive(Clone)]
pub struct CompletionTransport<F> {
    channels: Arc<Mutex<CompletionChannels>>,
    bind: F,
}

impl<F> CompletionTransport<F> {
    /// Attach a channel adapter, such as an interceptor, to each selected handle.
    /// The adapter must reuse its supplied connection.
    #[must_use]
    pub fn new(channels: CompletionChannels, bind: F) -> Self {
        Self {
            channels: Arc::new(Mutex::new(channels)),
            bind,
        }
    }
}
impl CompletionChannels {
    /// Consume a validated pool for use with the generated sidecar client.
    #[must_use]
    pub fn into_rpc_transport(
        self,
    ) -> CompletionTransport<fn(&WorkerChannel) -> tonic::transport::Channel> {
        CompletionTransport::new(self, WorkerChannel::channel)
    }
}
impl<F, S> Service<http::Request<Body>> for CompletionTransport<F>
where
    F: Fn(&WorkerChannel) -> S,
    S: Service<http::Request<Body>, Response = http::Response<Body>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        // Only the request identifies the service that must reserve capacity.
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let channel = {
            let mut channels = self
                .channels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match request.uri().path() {
                "/TaskHubSidecarService/CompleteActivityTask"
                | "/TaskHubSidecarService/CompleteOrchestratorTask"
                | "/TaskHubSidecarService/CompleteEntityTask"
                | "/TaskHubSidecarService/AbandonTaskActivityWorkItem"
                | "/TaskHubSidecarService/AbandonTaskOrchestratorWorkItem"
                | "/TaskHubSidecarService/AbandonTaskEntityWorkItem" => {
                    channels.next_completion().clone()
                }
                _ => channels.intake().clone(),
            }
        };
        let mut service = (self.bind)(&channel);
        Box::pin(async move {
            std::future::poll_fn(|cx| service.poll_ready(cx)).await?;
            service.call(request).await
        })
    }
}

/// Allocate a separate namespace for one owned sample run.
#[must_use]
pub fn sample_instance_id(sample: &str) -> String {
    format!("sample-{sample}-{}", uuid::Uuid::new_v4())
}

/// Return the successful result without copying its payload.
///
/// # Errors
/// Rejects missing metadata and all statuses other than Completed.
pub fn require_completed(state: Option<&OrchestrationState>) -> Result<&OrchestrationState> {
    let state = state.context("missing orchestration metadata")?;
    ensure!(
        state.orchestration_status == i32::from(OrchestrationStatus::Completed),
        "orchestration {} ended with status {}",
        state.instance_id,
        state.orchestration_status
    );
    Ok(state)
}

/// Retain the primary failure when independent cleanup also failed.
///
/// # Errors
/// Propagates either failure. Both appear in the error chain when applicable.
pub fn finish_cleanup<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (result, Ok(())) => result,
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            Err(primary.context(format!("cleanup failed: {cleanup:#}")))
        }
    }
}

/// Drive a generation alongside a scenario, then stop intake and bound the
/// shutdown wait. The caller retains the pinned owner on expiry and must
/// continue driving it to finish accepted work. Supply a lazy grace future
/// whose budget starts on its first poll.
///
/// # Errors
/// Reports cancellation, early worker exit, scenario failure and drain errors.
/// Expiry preserves accepted work and adds a deadline error to the result.
pub async fn run_with_worker<T>(
    handle: &WorkerHandle,
    mut owner: Pin<&mut impl Future<Output = Result<SessionReport>>>,
    scenario: impl Future<Output = Result<T>>,
    cancel: impl Future<Output = ()>,
    grace: impl Future<Output = ()>,
) -> Result<T> {
    let result = tokio::select! {
        biased;
        () = cancel => Err(ClientError::Cancelled.into()),
        report = owner.as_mut() => {
            if let Some(error) = report?.first_error {
                return Err(error);
            }
            anyhow::bail!("worker exited before scenario completion")
        }
        result = scenario => result,
    };
    handle.stop();
    tokio::select! {
        biased;
        report = owner.as_mut() => {
            let drain = report.and_then(|report| report.first_error.map_or(Ok(()), Err));
            finish_cleanup(result, drain)
        }
        () = grace => {
            let failure = match result {
                Ok(_) => anyhow!("wait for Run worker shutdown"),
                Err(error) => error.context("wait for Run worker shutdown"),
            };
            Err(failure.context(ClientError::DeadlineExceeded))
        }
    }
}

/// Delete an exclusively owned schedule. When creation was accepted but the
/// wait failed, observe its state before submitting a durable delete. The
/// caller supplies a paced observation interval and a fresh cleanup deadline.
///
/// # Errors
/// Reports an unknown creation outcome on lookup failure or expiry before
/// observation. Propagates delete failures without resubmitting the operation.
pub async fn delete_owned_schedule<B: ScheduleBackend>(
    schedule: &mut ScheduleClient<'_, B>,
    confirmed: bool,
    mut next_observation: impl AsyncFnMut(),
    deadline: impl Future<Output = ()>,
) -> Result<()> {
    tokio::pin!(deadline);
    if !confirmed {
        let observe = async {
            loop {
                match schedule.describe().await {
                    Ok(_) => return Ok(()),
                    Err(e)
                        if matches!(
                            e.downcast_ref::<ScheduleError>(),
                            Some(ScheduleError::NotFound(_))
                        ) =>
                    {
                        next_observation().await
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        tokio::select! {
            biased;
            () = &mut deadline => Err(anyhow::Error::from(ClientError::DeadlineExceeded)),
            result = observe => result,
        }
        .context("schedule creation outcome is unknown")?;
    }
    tokio::select! {
        biased;
        () = &mut deadline => Err(ClientError::DeadlineExceeded.into()),
        result = schedule.delete() => result,
    }
}

/// Management operations needed to remove a run's owned resources.
/// Implementations must target the same task hub as the live worker.
pub trait CleanupBackend {
    /// Read the runtime status without payloads. Missing instances return None.
    ///
    /// # Errors
    /// Propagate lookup errors and unknown statuses.
    fn status(
        &mut self,
        id: &str,
    ) -> impl Future<Output = Result<Option<OrchestrationStatus>>> + Send;
    /// Request termination of the specified instance.
    ///
    /// # Errors
    /// Propagate termination failures.
    fn terminate_owned(&mut self, id: &str) -> impl Future<Output = Result<()>> + Send;
    /// Wait for the requested instance to reach a terminal state.
    ///
    /// # Errors
    /// Propagate wait failures and timeouts.
    fn wait_terminal(
        &mut self,
        id: &str,
        remaining: Duration,
    ) -> impl Future<Output = Result<OrchestrationState>> + Send;
    /// Purge this terminated instance and its descendants.
    ///
    /// # Errors
    /// Propagate purge failures.
    fn purge_owned(&mut self, id: &str) -> impl Future<Output = Result<()>> + Send;
    /// Signal the entity's application-defined delete operation.
    ///
    /// # Errors
    /// Propagate signal delivery failures.
    fn delete_entity(&mut self, id: &EntityId) -> impl Future<Output = Result<()>> + Send;
    /// Read committed entity existence without fetching its state.
    ///
    /// # Errors
    /// Propagate entity read failures.
    fn entity_exists(&mut self, id: &EntityId) -> impl Future<Output = Result<bool>> + Send;
}

impl CleanupBackend for Client {
    async fn status(&mut self, id: &str) -> Result<Option<OrchestrationStatus>> {
        self.get(id, false)
            .await?
            .map(|state| {
                ensure!(state.instance_id == id, "unexpected orchestration instance");
                Ok(OrchestrationStatus::try_from(state.orchestration_status)?)
            })
            .transpose()
    }
    async fn terminate_owned(&mut self, id: &str) -> Result<()> {
        self.terminate(id, None, false).await
    }
    async fn wait_terminal(&mut self, id: &str, remaining: Duration) -> Result<OrchestrationState> {
        self.wait(id, remaining).await
    }
    async fn purge_owned(&mut self, id: &str) -> Result<()> {
        self.purge(id, true).await.map(|_| ())
    }
    async fn delete_entity(&mut self, id: &EntityId) -> Result<()> {
        self.signal_entity_with_options(id, "delete", Default::default())
            .await
    }
    async fn entity_exists(&mut self, id: &EntityId) -> Result<bool> {
        Ok(self.get_entity(id, false).await?.is_some())
    }
}

/// Clean up explicitly owned instances and entities while the worker remains
/// live. Submit every delete before checking for missing state. Use a fresh
/// budget independent of the expired scenario and a paced observation future.
///
/// # Errors
/// Reports all observed management errors and deadline expiry. Never purges
/// an instance whose termination was not confirmed.
pub async fn cleanup_owned(
    backend: &mut impl CleanupBackend,
    ids: &[String],
    entities: &[EntityId],
    budget: Duration,
    mut next_observation: impl AsyncFnMut(),
) -> Result<()> {
    let end = Instant::now()
        .checked_add(budget)
        .context("invalid cleanup budget")?;
    let mut failures: Result<()> = Ok(());
    let work = async {
        let mut record = |error| {
            failures = finish_cleanup(std::mem::replace(&mut failures, Ok(())), Err(error));
        };
        for id in ids {
            let remove = async {
                let Some(status) = backend.status(id).await? else {
                    return Ok(());
                };
                if !status.is_complete() {
                    backend.terminate_owned(id).await?;
                    let state = backend
                        .wait_terminal(id, end.saturating_duration_since(Instant::now()))
                        .await?;
                    ensure!(
                        state.instance_id == *id
                            && OrchestrationStatus::try_from(state.orchestration_status)?
                                .is_complete(),
                        "termination was not confirmed"
                    );
                }
                backend.purge_owned(id).await
            }
            .await;
            if let Err(e) = remove
                && e.downcast_ref::<ClientError>() != Some(&ClientError::InstanceNotFound)
                && !e
                    .downcast_ref::<Status>()
                    .is_some_and(|s| s.code() == tonic::Code::NotFound)
            {
                record(e.context(format!("clean up {id}")));
            }
        }
        let mut accepted = Vec::with_capacity(entities.len());
        for id in entities {
            match backend.delete_entity(id).await {
                Ok(()) => accepted.push(id),
                Err(e) => record(e.context(format!("delete {id}"))),
            }
        }
        while !accepted.is_empty() {
            let mut waiting = Vec::with_capacity(accepted.len());
            for id in accepted {
                match backend.entity_exists(id).await {
                    Ok(false) => {}
                    Ok(true) => waiting.push(id),
                    Err(e) => record(e.context(format!("observe deletion of {id}"))),
                }
            }
            accepted = waiting;
            if !accepted.is_empty() {
                next_observation().await;
            }
        }
    };
    let deadline = tokio::time::timeout_at(end, work)
        .await
        .map_err(|_| anyhow::Error::from(ClientError::DeadlineExceeded));
    finish_cleanup(failures, deadline)
}

/// Enforce a Go-compatible per-call send limit before transferring a unary
/// request to a generated tonic client. Keep metadata and extensions intact.
/// The limit applies to the protobuf payload before compression and framing.
///
/// # Errors
/// Returns ResourceExhausted if the protobuf message exceeds the byte limit.
pub fn worker_request_with_limit<T: prost::Message>(
    request: tonic::Request<T>,
    limit: usize,
) -> Result<tonic::Request<T>, Status> {
    let size = request.get_ref().encoded_len();
    if size > limit {
        return Err(Status::resource_exhausted(format!(
            "worker request of {size} bytes exceeds {limit} bytes"
        )));
    }
    Ok(request)
}
