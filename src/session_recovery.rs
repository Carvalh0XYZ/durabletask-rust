//! Reconnecting worker sessions for the Go-compatible admission and settlement APIs.
//! Adapted from Microsoft durabletask-go/client/grpc_worker.go (Apache-2.0).
//!
//! Use [Session::run] with a [crate::worker_drain::worker_run] pair. Request
//! graceful shutdown with the handle while continuing to poll the run future.
//! Every callback must return the settlement matching its original work kind.
//! The worker binds the lease token and retains the original connection group.

use crate::{
    Authentication, Client,
    resilience::{StreamEnd, WorkerPolicy},
    streamed_history::{HeldLocks, WorkerLimits},
    wire::{
        ActivityResponse, EntityBatchResult, OrchestratorRequest, OrchestratorResponse, WorkItem,
        task_hub_sidecar_service_client::TaskHubSidecarServiceClient as Stub,
        work_item::Request as Work,
    },
    worker_completion::{PANICKED, failed_turn, failure, held_locks, panicked_turn},
    worker_drain::{Intake, WorkerRun},
    worker_filters::{
        Admission, CompletionChannels, Outcome, OwnedChannels, RetryScope, Settlement,
        WorkerChannel, WorkerIo, lease_expired, retryable_status,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use std::{
    any::Any,
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, oneshot, watch},
    task::JoinSet,
};
use tonic::{Code, Status};

/// How to acquire the next stream's connection group.
pub enum Connections {
    /// Dial the client's configured endpoint. Zero shares intake for settlements.
    Fresh(i32),
    /// Caller-owned emulator transports. Reuse the same handles on reconnect.
    Borrowed(CompletionChannels),
    /// Factory-owned emulator transports. Drop closes all reservations.
    Owned(OwnedChannels),
}

/// Receive from a cooperatively cancellable transport. The cancellation
/// callback must wake the receive future. A scheduler status already in
/// flight wins over the local timeout. A delivery after expiry has lost its lease.
///
/// # Errors
/// Returns [StreamEnd::SilentDisconnect] on local cancellation or a late
/// delivery. Preserves other transport errors.
pub async fn receive_until(
    receive: impl Future<Output = Result<Option<WorkItem>>>,
    deadline: impl Future<Output = ()>,
    cancel: impl FnOnce(),
) -> Result<Option<WorkItem>> {
    tokio::pin!(receive);
    tokio::select! {
        biased;
        result = &mut receive => return result,
        () = deadline => cancel(),
    }
    if let Err(error) = receive.await
        && !error.is::<oneshot::error::RecvError>()
        && !error
            .downcast_ref::<Status>()
            .is_some_and(|s| s.code() == Code::Cancelled)
    {
        return Err(error);
    }
    Err(StreamEnd::SilentDisconnect.into())
}

fn transient(error: &anyhow::Error) -> bool {
    error.downcast_ref::<StreamEnd>() == Some(&StreamEnd::SilentDisconnect)
        || error
            .downcast_ref::<Status>()
            .is_some_and(|s| retryable_status(s, RetryScope::Intake))
}

enum Routes {
    Shared,
    Separate(CompletionChannels),
    Owned(OwnedChannels),
}
impl Routes {
    fn pool(&mut self) -> Result<Option<&mut CompletionChannels>> {
        match self {
            Self::Shared => Ok(None),
            Self::Separate(pool) => Ok(Some(pool)),
            Self::Owned(group) => Ok(Some(group.channels().context("closed connection group")?)),
        }
    }
}

fn on_channel(template: &Client, channel: &WorkerChannel) -> Client {
    let mut client = template.clone();
    client.rpc = Client::apply_message_limits(Stub::new(channel.channel()), client.message_limits);
    client
}

struct Group {
    intake: Client,
    routes: Mutex<Routes>,
}
impl Group {
    async fn open(template: &Client, connections: Connections) -> Result<Self> {
        let mut routes = match connections {
            Connections::Fresh(0) => {
                let channel = dial(template).await?;
                return Ok(Self {
                    intake: on_channel(template, &channel),
                    routes: Mutex::new(Routes::Shared),
                });
            }
            Connections::Fresh(count) => Routes::Separate(
                CompletionChannels::from_factory(count, &[], async || dial(template).await).await?,
            ),
            external => {
                ensure!(
                    matches!(template.auth, Authentication::Anonymous),
                    "external channels require an emulator client"
                );
                match external {
                    Connections::Borrowed(pool) => Routes::Separate(pool),
                    Connections::Owned(pool) => Routes::Owned(pool),
                    Connections::Fresh(_) => unreachable!(),
                }
            }
        };
        let pool = routes.pool()?.context("missing worker channels")?;
        ensure!(
            pool.scoped_to(&template.endpoint),
            "connection group endpoint mismatch"
        );
        Ok(Self {
            intake: on_channel(template, pool.intake()),
            routes: Mutex::new(routes),
        })
    }
    fn completion(&self) -> Result<Client> {
        let mut routes = self
            .routes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(match routes.pool()? {
            None => self.intake.clone(),
            Some(pool) => on_channel(&self.intake, pool.next_completion()),
        })
    }
}
async fn dial(template: &Client) -> Result<WorkerChannel> {
    // The endpoint's own limit covers TCP only, not a TLS handshake that stalls.
    let limit = crate::connection_options::Limits::default().hello_timeout;
    tokio::time::timeout(limit, WorkerChannel::connect(&template.endpoint))
        .await
        .map_err(|_| Status::unavailable("worker dial timed out"))?
        .map_err(|e| Status::unavailable(format!("worker dial failed: {e}")).into())
}

struct Route {
    group: Arc<Group>,
}
impl WorkerIo for Route {
    async fn history(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        WorkerIo::history(&mut self.group.intake.clone(), request, limits, policy).await
    }
    async fn settle(&mut self, rpc: Settlement) -> Result<()> {
        WorkerIo::settle(&mut self.group.completion()?, rpc).await
    }
}

fn kind(item: &WorkItem) -> Result<usize> {
    match item.request {
        Some(Work::ActivityRequest(_)) => Ok(0),
        Some(Work::OrchestratorRequest(_)) => Ok(1),
        Some(Work::EntityRequest(_) | Work::EntityRequestV2(_)) => Ok(2),
        _ => bail!("missing or unsupported work item"),
    }
}
fn release(item: &WorkItem) -> Result<Settlement> {
    ensure!(
        !item.completion_token.is_empty(),
        "missing completion token"
    );
    let request = match item.request {
        Some(Work::ActivityRequest(_)) => Work::ActivityRequest(Default::default()),
        Some(Work::OrchestratorRequest(_)) => Work::OrchestratorRequest(Default::default()),
        Some(Work::EntityRequest(_)) => Work::EntityRequest(Default::default()),
        Some(Work::EntityRequestV2(_)) => Work::EntityRequestV2(Default::default()),
        _ => bail!("missing or unsupported work item"),
    };
    Ok(Settlement::Abandon(WorkItem {
        completion_token: item.completion_token.clone(),
        request: Some(request),
    }))
}
// Only confirmed settlement resets the recovery backoff. Ownership loss
// ends the delivery without confirming it or requesting a reconnect.
async fn abandon(
    admission: &Admission<'_>,
    io: &mut impl WorkerIo,
    rpc: Settlement,
) -> Result<Outcome> {
    match admission
        .subscription
        .settle_on(io, "abandon worker task", rpc)
        .await
    {
        Ok(()) => Ok(Outcome::Abandoned),
        Err(error) if lease_expired(&error) => Ok(Outcome::Expired),
        Err(error) => Err(error),
    }
}

/// What a failed executor needs to fail its own item. It consumes the rest.
enum Unwound {
    Activity(ActivityResponse),
    Orchestration(Box<OrchestratorResponse>, HeldLocks),
    Entity,
}
impl Unwound {
    fn of(item: &WorkItem) -> Result<Self> {
        Ok(match &item.request {
            Some(Work::ActivityRequest(req)) => Self::Activity(ActivityResponse {
                instance_id: req
                    .orchestration_instance
                    .as_ref()
                    .map(|i| i.instance_id.clone())
                    .unwrap_or_default(),
                task_id: req.task_id,
                ..Default::default()
            }),
            Some(Work::OrchestratorRequest(req)) => Self::Orchestration(
                Box::new(OrchestratorResponse {
                    instance_id: req.instance_id.clone(),
                    completion_token: item.completion_token.clone(),
                    orchestration_trace_context: req.orchestration_trace_context.clone(),
                    ..Default::default()
                }),
                held_locks(req),
            ),
            Some(Work::EntityRequest(_) | Work::EntityRequestV2(_)) => Self::Entity,
            _ => bail!("missing or unsupported work item"),
        })
    }
    /// Another delivery would meet the same history. End the instance, as Go does.
    fn changed(self, error: anyhow::Error, limits: WorkerLimits) -> Result<Settlement> {
        let Self::Orchestration(reply, locks) = self else {
            return Err(error);
        };
        let details = crate::replay::failure(error);
        Ok(Settlement::Orchestration(
            failed_turn(*reply, details, limits, locks)?.response,
        ))
    }
    fn settle(self, limits: WorkerLimits) -> Result<Settlement> {
        Ok(match self {
            Self::Activity(reply) => Settlement::Activity(ActivityResponse {
                failure_details: Some(failure("TaskActivityPanic", PANICKED[0])),
                ..reply
            }),
            Self::Orchestration(reply, locks) => {
                Settlement::Orchestration(panicked_turn(*reply, limits, locks)?.response)
            }
            Self::Entity => Settlement::Entity(EntityBatchResult {
                failure_details: Some(failure("EntityBatchFailure", PANICKED[2])),
                ..Default::default()
            }),
        })
    }
}

/// The transport of one delivery, with what it already tried to send.
struct Attempt<I> {
    io: I,
    settled: bool,
    abandoned: bool,
}
impl<I: WorkerIo> WorkerIo for Attempt<I> {
    fn wait(&mut self, delay: Duration) -> impl Future<Output = ()> {
        self.io.wait(delay)
    }
    async fn history(
        &mut self,
        request: OrchestratorRequest,
        limits: WorkerLimits,
        policy: WorkerPolicy,
    ) -> Result<OrchestratorRequest> {
        self.io.history(request, limits, policy).await
    }
    async fn settle(&mut self, rpc: Settlement) -> Result<()> {
        self.settled = true;
        self.abandoned = matches!(rpc, Settlement::Abandon(_));
        self.io.settle(rpc).await
    }
}

async fn unwinding<T>(
    work: impl Future<Output = T>,
) -> std::result::Result<T, Box<dyn Any + Send>> {
    let mut work = pin!(work);
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        },
    )
    .await
}

// Go waits this long before it returns a refused item to the scheduler.
const EXECUTOR_RETRY: Duration = Duration::from_secs(1);

// The log names only the kind of work and the gRPC code. The error itself can
// hold application data and goes to the host's observer.
fn report(observer: Option<&dyn SessionObserver>, work: usize, stage: &str, error: &anyhow::Error) {
    let kind = ["activity", "orchestration", "entity"][work];
    let code = error
        .downcast_ref::<Status>()
        .map_or_else(String::new, |s| format!(" ({:?})", s.code()));
    eprintln!("{kind} {stage}{code}");
    if let Some(observer) = observer
        && catch_unwind(AssertUnwindSafe(|| observer.executor_error(error))).is_err()
    {
        eprintln!("session observer panicked");
    }
}

/// Settle one delivery. A fault of its executor stays with this item: a panic
/// and a changed workflow history fail it, any other error releases it after a
/// pause. Only a transport error returns to the worker.
pub(crate) async fn deliver<F: Future<Output = Result<Settlement>>>(
    admission: &Admission<'_>,
    observer: Option<&dyn SessionObserver>,
    io: impl WorkerIo,
    item: WorkItem,
    execute: impl FnOnce(WorkItem) -> F,
) -> Result<Outcome> {
    let expected = kind(&item)?;
    let fallback = release(&item)?;
    let mut route = Attempt {
        io,
        settled: false,
        abandoned: false,
    };
    let limits = admission.limits;
    let result = admission
        .dispatch(&mut route, item, async move |work| {
            let unwound = Unwound::of(&work)?;
            let response = match unwinding(async move { execute(work).await }).await {
                Ok(Ok(response)) => response,
                Ok(Err(error)) if error.is::<crate::DeterministicMismatch>() => {
                    let stage = "history does not match the code; failing the item";
                    report(observer, expected, stage, &error);
                    unwound.changed(error, limits)?
                }
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    let error = anyhow::anyhow!(PANICKED[expected]);
                    report(
                        observer,
                        expected,
                        "executor panicked; failing the item",
                        &error,
                    );
                    unwound.settle(limits)?
                }
            };
            match &response {
                Settlement::Activity(_) if expected == 0 => {}
                Settlement::Orchestration(_) if expected == 1 => {}
                Settlement::Entity(_) if expected == 2 => {}
                Settlement::Abandon(item) if kind(item)? == expected => {}
                _ => bail!("wrong settlement for delivery"),
            }
            Ok(response)
        })
        .await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) if route.abandoned => Err(error),
        // The scheduler refused the completion. Release the item at once, as Go does.
        Err(error) if route.settled => {
            let stage = "completion refused; abandoning the item";
            report(observer, expected, stage, &error);
            abandon(admission, &mut route, fallback).await
        }
        Err(error) => {
            report(
                observer,
                expected,
                "executor failed; abandoning the item after 1 s",
                &error,
            );
            // The same item can come back at once. Hold its slot to pace a permanent error.
            route.wait(EXECUTOR_RETRY).await;
            abandon(admission, &mut route, fallback).await
        }
    }
}

/// The reason a session stopped admitting work from this generation.
#[derive(Debug)]
pub enum Recovery<'a> {
    /// This delivery crossed the deadline. Its lease has already ended.
    SilentDisconnect(Option<&'a WorkItem>),
    /// An unconfirmed release started a drain while the other leases remain live.
    UnconfirmedAbandonment,
}

/// Optional, per-session hooks for host instrumentation and cooperative
/// handoff. A host may observe decoded frames but cannot substitute work,
/// change a scheduler status, or transfer a lease to a different client.
pub trait SessionObserver: Send + Sync {
    /// Await host-side processing before admission. The silence budget
    /// includes this step. On expiry the transport closes first, then the
    /// receiver resolves with Ok. Finish cleanup promptly. Shutdown or a
    /// settlement drain can drop this future, so it must be cancellation-safe.
    fn received(
        &self,
        _frame: Result<Option<&WorkItem>, &Status>,
        _cancelled: oneshot::Receiver<()>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(std::future::ready(()))
    }

    /// A task released its slot. True means a confirmed acknowledgement,
    /// false means the lease expired. Errors denote unconfirmed settlement.
    fn settlement(&self, _result: Result<bool, &anyhow::Error>) {}

    /// The executor returned an error, a wrong settlement or a panic. After an
    /// error the session waits one second and abandons the item. After a panic
    /// or a [crate::DeterministicMismatch] it fails the item. The text can hold application data, so filter it
    /// before you log it. This can run on several tasks at the same time.
    fn executor_error(&self, _error: &anyhow::Error) {}

    /// Observe the winning recovery cause once for this stream.
    fn recovery(&self, _reason: Recovery<'_>) {}
}

type Cleanup = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Read {
    frame: Result<Option<WorkItem>, Status>,
    // Present only after the stream has been dropped. Keep the original
    // frame until the cooperative receive has completely unwound.
    expired: Option<Cleanup>,
}

type Clock = dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync;
// Hold each slot through observation of the settlement so opt-in recovery
// can fence the generation before queued work takes the released slot.
type Job = (tokio::sync::OwnedSemaphorePermit, Result<bool>);
type Jobs = JoinSet<Job>;

#[derive(Default)]
struct Progress {
    message: bool,
    confirmed: bool,
    recovering: bool,
    confirmed_during_drain: bool,
}

/// A reusable worker configuration. Each run owns a new set of slots and a
/// fresh reconnect schedule. The supplied client retains hub and auth scope.
pub struct Session {
    client: Client,
    worker_id: String,
    admission: Arc<Admission<'static>>,
    timer: Box<Clock>,
    recovery: Option<Box<Clock>>,
    observer: Option<Arc<dyn SessionObserver>>,
}
impl Session {
    /// # Errors
    /// Rejects a missing worker ID or invalid metadata before dialing.
    pub fn new(client: Client, worker_id: &str, admission: Admission<'static>) -> Result<Self> {
        ensure!(!worker_id.trim().is_empty(), "empty worker ID");
        worker_id.parse::<tonic::metadata::AsciiMetadataValue>()?;
        Ok(Self {
            client,
            worker_id: worker_id.into(),
            admission: Arc::new(admission),
            timer: Box::new(|d| Box::pin(tokio::time::sleep(d))),
            recovery: None,
            observer: None,
        })
    }
    /// Attach a host observer. The normal path has no handoff allocation.
    #[must_use]
    pub fn with_observer(mut self, observer: impl SessionObserver + 'static) -> Self {
        self.observer = Some(Arc::new(observer));
        self
    }

    /// Supply the host's silence timer. Each received message starts a fresh timer.
    #[must_use]
    pub fn with_idle_timer<F: Future<Output = ()> + Send + 'static>(
        mut self,
        timer: impl Fn(Duration) -> F + Send + Sync + 'static,
    ) -> Self {
        self.timer = Box::new(move |delay| Box::pin(timer(delay)));
        self
    }

    /// By default, unconfirmed abandonment leaves intake open. Opt in to
    /// stopping admission on the first unconfirmed abandonment. Let other work
    /// finish on this stream until the supplied 30-second timer expires.
    /// Pass `tokio::time::sleep` to use the runtime clock. Graceful shutdown
    /// supersedes the recovery deadline.
    #[must_use]
    pub fn with_recovery_timer<F: Future<Output = ()> + Send + 'static>(
        mut self,
        timer: impl Fn(Duration) -> F + Send + Sync + 'static,
    ) -> Self {
        self.recovery = Some(Box::new(move |delay| Box::pin(timer(delay))));
        self
    }

    /// Dial one intake connection and zero to eight independent completion
    /// connections on each attempt. Use the configured reconnect backoff.
    ///
    /// # Errors
    /// Reports initial setup, non-retryable intake and unconfirmed release errors.
    pub async fn run<F>(
        &self,
        run: WorkerRun,
        additional: i32,
        execute: impl Fn(WorkItem) -> F + Send + Sync + 'static,
    ) -> Result<()>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        self.run_with(
            run,
            move || std::future::ready(Ok(Connections::Fresh(additional))),
            execute,
            tokio::time::sleep,
        )
        .await
    }
    /// Use an allocation provider and a host-managed reconnect delay. An
    /// allocation is consumed by exactly one generation. External pools are
    /// restricted to the client's anonymous loopback endpoint.
    ///
    /// # Errors
    /// Reports setup, non-retryable transport and unconfirmed release errors.
    pub async fn run_with<F>(
        &self,
        run: WorkerRun,
        allocate: impl AsyncFnMut() -> Result<Connections>,
        execute: impl Fn(WorkItem) -> F + Send + Sync + 'static,
        wait: impl AsyncFnMut(Duration),
    ) -> Result<()>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        self.drive(run, allocate, execute, wait, watch::channel(false).0)
            .await
    }

    /// A run-context cancellation requests a graceful drain just like the
    /// paired worker handle. The separate force signal interrupts outstanding
    /// processing, including in-flight acknowledgements whose outcome is unknown.
    ///
    /// # Errors
    /// Returns the underlying run error, or a cancelled status on forced stop.
    pub async fn run_until<F>(
        &self,
        run: WorkerRun,
        allocate: impl AsyncFnMut() -> Result<Connections>,
        execute: impl Fn(WorkItem) -> F + Send + Sync + 'static,
        wait: impl AsyncFnMut(Duration),
        shutdown: impl Future<Output = ()>,
        force: impl Future<Output = ()>,
    ) -> Result<()>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let mut intake = run.intake();
        let (inner, handle) = crate::worker_drain::worker_run();
        let (abort, _) = watch::channel(false);
        let driver = self.drive(inner, allocate, execute, wait, abort.clone());
        tokio::pin!(driver, force, shutdown);
        let mut stopping = false;
        loop {
            tokio::select! {
                biased;
                () = &mut force => {
                    abort.send_replace(true);
                    handle.stop();
                    let _ = driver.await;
                    drop(run);
                    return Err(Status::cancelled("worker shutdown forced").into());
                }
                () = &mut shutdown, if !stopping => {
                    stopping=true;
                    handle.stop();
                }
                _ = intake.accept(std::future::pending::<Result<()>>()), if !stopping => {
                    stopping=true;
                    handle.stop();
                }
                result = &mut driver => return run.finish(result),
            }
        }
    }

    async fn drive<F>(
        &self,
        run: WorkerRun,
        mut allocate: impl AsyncFnMut() -> Result<Connections>,
        execute: impl Fn(WorkItem) -> F + Send + Sync + 'static,
        mut wait: impl AsyncFnMut(Duration),
        force: watch::Sender<bool>,
    ) -> Result<()>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let mut intake = run.intake();
        let execute = Arc::new(execute);
        let request = self.admission.subscription.request();
        let slots = [
            request.max_concurrent_activity_work_items,
            request.max_concurrent_orchestration_work_items,
            request.max_concurrent_entity_work_items,
        ]
        .map(|n| Arc::new(Semaphore::new(n as usize)));
        let mut previous = Jobs::new();
        let mut backoff = self.admission.subscription.reconnect;
        let mut settlement_backoff = backoff;
        let mut first = true;
        let result = async {
            loop {
                if !first
                    && intake
                        .accept(async {
                            wait(backoff.next_delay()).await;
                            Ok(())
                        })
                        .await?
                        .is_none()
                {
                    return Ok(());
                }
                let opened = intake
                    .accept(async {
                        let group = Group::open(&self.client, allocate().await?).await?;
                        let stream = group
                            .intake
                            .clone()
                            .open_worker_stream(
                                &self.worker_id,
                                self.admission.policy,
                                request.clone(),
                            )
                            .await
                            .context("worker Hello or GetWorkItems failed")?;
                        Ok((Arc::new(group), stream))
                    })
                    .await;
                let (group, stream) = match opened {
                    Ok(Some(pair)) => pair,
                    Ok(None) => return Ok(()),
                    Err(error) if !first && transient(&error) => continue,
                    Err(error) => return Err(error),
                };
                first = false;
                let mut stream = Some(stream);
                let mut active = Jobs::new();
                let mut progress = Progress::default();
                let end = self
                    .consume(
                        Turn {
                            force: &force,
                            intake: &mut intake,
                            stream: &mut stream,
                            group: &group,
                            slots: &slots,
                            active: &mut active,
                            previous: &mut previous,
                            progress: &mut progress,
                        },
                        &execute,
                    )
                    .await;
                if intake.stopped() || end.as_ref().is_err_and(|e| !transient(e)) {
                    let drained = self.drain(&mut active, true).await;
                    drop(stream);
                    drop(group);
                    end.context("work item stream stopped with a non-retryable error")?;
                    return drained;
                }
                drop(stream);
                drop(group);
                let retired = self.drain(&mut previous, false).await;
                previous = active;
                retired?;
                if progress.message {
                    backoff.reset()
                }
                if progress.confirmed {
                    settlement_backoff.reset()
                }
                if progress.recovering {
                    backoff = settlement_backoff;
                    settlement_backoff.next_delay();
                }
                if progress.confirmed_during_drain {
                    settlement_backoff.reset()
                }
            }
        }
        .await;
        let drained = self.drain(&mut previous, true).await;
        run.finish(result.and(drained))
    }

    async fn consume<F>(
        &self,
        turn: Turn<'_>,
        execute: &Arc<impl Fn(WorkItem) -> F + Send + Sync + 'static>,
    ) -> Result<()>
    where
        F: Future<Output = Result<Settlement>> + Send + 'static,
    {
        let mut abort = turn.force.subscribe();
        let mut queued = VecDeque::new();

        let request = self.admission.subscription.request();
        let limits = [
            request.max_concurrent_activity_work_items,
            request.max_concurrent_orchestration_work_items,
            request.max_concurrent_entity_work_items,
        ]
        .map(|v| v as usize + 1);
        let mut counts = [0usize; 3];
        loop {
            let read = self.read(turn.stream);
            tokio::pin!(read);
            loop {
                if turn.intake.stopped() {
                    let mut route = Route {
                        group: turn.group.clone(),
                    };
                    let mut failure = None;
                    for (_, item) in queued {
                        let rpc = release(&item)?;
                        let result = tokio::select! {
                            biased;
                            _ = abort.wait_for(|forced| *forced) => return Ok(()),
                            result = abandon(&self.admission,&mut route,rpc) => result,
                        };
                        if let Err(error) = result {
                            failure.get_or_insert(error);
                        }
                    }
                    return failure.map_or(Ok(()), Err);
                }
                let can_receive = counts
                    .iter()
                    .zip(limits)
                    .all(|(count, limit)| *count < limit);
                let received = tokio::select! {
                    biased;
                    _ = turn.intake.accept(std::future::pending::<Result<()>>()) => continue,
                    message = &mut read, if can_receive => {
                        if let Some(cleanup) = message.expired {
                            // The stream has released all waiting leases. Never enter
                            // the normal stop/abandon or slot-admission paths again.
                            queued.clear();
                            self.finish_cancelled(cleanup, turn.active, &mut abort).await?;
                            let buffered = match message.frame {
                                Err(status) if status.code() != Code::Cancelled => return Err(status.into()),
                                Err(_) => None,
                                Ok(item) => item,
                            };
                            turn.progress.message |= buffered.is_some();
                            if let Some(observer) = &self.observer {
                                observer.recovery(Recovery::SilentDisconnect(buffered.as_ref()));
                            }
                            if turn.intake.stopped() { return Ok(()) }
                            return Err(StreamEnd::SilentDisconnect.into());
                        }
                        let Some(item) = message.frame? else { return Ok(()) };
                        turn.progress.message = true;
                        if !matches!(item.request, Some(Work::HealthPing(_))) {
                            let index = kind(&item)?;
                            ensure!(!item.completion_token.is_empty(),"missing completion token");
                            counts[index] += 1;
                            queued.push_back((index, item));
                        }
                        true
                    }
                    Some(job) = turn.active.join_next(), if !turn.active.is_empty() => {
                        match (self.completed(job?), &self.recovery) {
                            (Ok(confirmed), _) => turn.progress.confirmed |= confirmed,
                            (Err(_), None) => {}
                            (Err(_), Some(timer)) => {
                                turn.progress.recovering = true;
                                if let Some(observer) = &self.observer {
                                    observer.recovery(Recovery::UnconfirmedAbandonment);
                                }
                                let deadline = timer(Duration::from_secs(30));
                                tokio::pin!(deadline);
                                while !turn.active.is_empty() {
                                    tokio::select! {
                                        biased;
                                        _ = turn.intake.accept(std::future::pending::<Result<()>>()) => return Ok(()),
                                        () = &mut deadline => return Ok(()),
                                        Some(result) = turn.active.join_next() => {
                                            if let Ok(confirmed) = self.completed(result?) {
                                                turn.progress.confirmed_during_drain |= confirmed;
                                            }
                                        }
                                    }
                                }
                                return Ok(())
                            }
                        }
                        false
                    }
                    Some(job) = turn.previous.join_next(), if !turn.previous.is_empty() => {
                        // A retired generation cannot fence the new stream.
                        let _ = self.completed(job?);
                        false
                    }
                };
                if turn.intake.stopped() {
                    continue;
                }
                let mut pos = 0;
                while pos < queued.len() {
                    let index = queued[pos].0;
                    let Ok(permit) = turn.slots[index].clone().try_acquire_owned() else {
                        pos += 1;
                        continue;
                    };
                    let (_, item) = queued.remove(pos).context("missing queued work")?;
                    counts[index] -= 1;
                    let callback = execute.clone();
                    let group = turn.group.clone();
                    let admission = self.admission.clone();
                    let observer = self.observer.clone();
                    let mut cancelled = turn.force.subscribe();
                    turn.active.spawn(async move {
                        let result = tokio::select! {
                            biased;
                            _ = cancelled.wait_for(|forced| *forced) => Ok(false),
                            outcome = deliver(&admission, observer.as_deref(), Route { group }, item, move |item| callback(item)) => outcome.map(|outcome| outcome != Outcome::Expired),
                        };
                        (permit,result)
                    });
                }
                if received {
                    break;
                }
            }
        }
    }

    fn completed(&self, (permit, result): Job) -> Result<bool> {
        drop(permit);
        if result.is_err() {
            eprintln!("the scheduler did not confirm a settlement");
        }
        if let Some(observer) = &self.observer {
            observer.settlement(result.as_ref().copied());
        }
        result
    }

    /// Wait for the open work. The last drain of a run reports the first
    /// settlement that the scheduler did not confirm. Before that, the observer
    /// has it and the session continues.
    async fn drain(&self, jobs: &mut Jobs, last: bool) -> Result<()> {
        let mut result = Ok(());
        while let Some(job) = jobs.join_next().await {
            match job {
                Ok(job) => {
                    if let Err(error) = self.completed(job)
                        && last
                    {
                        result = result.and(Err(error));
                    }
                }
                Err(error) => result = result.and(Err(error.into())),
            }
        }
        result
    }

    async fn finish_cancelled(
        &self,
        mut cleanup: Cleanup,
        active: &mut Jobs,
        abort: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        loop {
            tokio::select! {
                biased;
                _ = abort.wait_for(|forced| *forced) => return Ok(()),
                () = &mut cleanup => return Ok(()),
                Some(job) = active.join_next(), if !active.is_empty() => {
                    // Only release the slot. Silence already retired this stream.
                    let _ = self.completed(job?);
                }
            }
        }
    }

    async fn read(&self, stream: &mut Option<tonic::Streaming<WorkItem>>) -> Read {
        let mut deadline = (self.timer)(self.admission.subscription.idle);
        let Some(live) = stream.as_mut() else {
            return Read {
                frame: Ok(None),
                expired: Some(Box::pin(std::future::ready(()))),
            };
        };
        let (frame, expired) = {
            let receive = live.message();
            tokio::pin!(receive);
            tokio::select! {
                biased;
                () = &mut deadline => {
                    // Take an already buffered trailer without waiting on the
                    // network after expiry. A late delivery has no valid lease.
                    let frame = tokio::select! {
                        biased;
                        result = &mut receive => result,
                        () = std::future::ready(()) => Ok(None),
                    };
                    (frame, true)
                }
                result = &mut receive => (result, false),
            }
        };
        if expired {
            drop(stream.take());
            return Read {
                frame,
                expired: Some(Box::pin(std::future::ready(()))),
            };
        }
        let Some(observer) = &self.observer else {
            return Read {
                frame,
                expired: None,
            };
        };
        let (cancel, cancelled) = oneshot::channel();
        let mut handoff = observer.received(frame.as_ref().map(Option::as_ref), cancelled);
        tokio::select! {
            biased;
            () = &mut deadline => {
                drop(stream.take());
                let _ = cancel.send(());
                Read { frame, expired: Some(handoff) }
            }
            () = &mut handoff => Read { frame, expired: None },
        }
    }
}
struct Turn<'a> {
    force: &'a watch::Sender<bool>,
    intake: &'a mut Intake,
    stream: &'a mut Option<tonic::Streaming<WorkItem>>,
    group: &'a Arc<Group>,
    slots: &'a [Arc<Semaphore>; 3],
    active: &'a mut Jobs,
    previous: &'a mut Jobs,
    progress: &'a mut Progress,
}

/// Join an external pool reservation to its in-progress dial. Pass the returned
/// allocation directly to [OwnedChannels::acquire]. If that future is itself
/// dropped, the reservation is released even before the dial returns.
pub async fn ready_channel(
    owner: Arc<dyn crate::worker_filters::ChannelOwner>,
    dial: impl Future<Output = Result<WorkerChannel>>,
    cancelled: impl Future<Output = ()>,
) -> crate::worker_filters::ChannelAllocation {
    struct Reservation(Option<Arc<dyn crate::worker_filters::ChannelOwner>>);
    impl Drop for Reservation {
        fn drop(&mut self) {
            if let Some(owner) = self.0.take() {
                let _ = owner.close();
            }
        }
    }
    let mut guard = Reservation(Some(owner));
    let channel = tokio::select! {
        biased;
        () = cancelled => Err(Status::cancelled("worker channel did not become ready").into()),
        result = dial => result.map(Some),
    };
    crate::worker_filters::ChannelAllocation {
        channel,
        owner: guard.0.take(),
    }
}
