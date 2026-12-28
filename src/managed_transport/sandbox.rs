//! Sandbox profile management and activity worker registration. Registration
//! retains a channel across transient errors and replaces closed channels only.
use super::*;
// Profile configuration, declarations and registration share one activity type.
pub use crate::sandbox_profile::{Activity, ProfileOptions, WorkerProfile, build_profiles};
use crate::{
    resource_id::{Role, Scheduler},
    sandbox_profile::{Heartbeat, Payload, Routing, WorkerMessage},
    worker_options::{Backoff, Filters, Registry, Selection, WorkerOptions, WorkerSubscription},
};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::atomic::{AtomicI32, Ordering},
    task::Poll,
};
use tokio::time::{Interval, MissedTickBehavior, interval_at};
use tonic::{
    client::Grpc,
    codegen::{http::uri::PathAndQuery, tokio_stream::Stream},
    transport::Channel,
};
use tonic_prost::ProstCodec;

const CONNECT: &str =
    "/microsoft.durabletask.sandboxes.SandboxActivities/ConnectSandboxActivityWorker";
const DECLARE: &str =
    "/microsoft.durabletask.sandboxes.SandboxActivities/DeclareSandboxWorkerProfile";
const REMOVE: &str =
    "/microsoft.durabletask.sandboxes.SandboxActivities/RemoveSandboxWorkerProfile";

#[derive(Clone, PartialEq, Message)]
pub struct RemoveProfile {
    #[prost(string, tag = "1")]
    pub worker_profile_id: String,
}
#[derive(Clone, PartialEq, Message)]
pub struct SessionResult {
    #[prost(string, tag = "1")]
    pub message: String,
}

#[derive(Clone, Default)]
pub struct ActivityCount(Arc<AtomicI32>);
impl ActivityCount {
    pub fn active(&self) -> i32 {
        self.0.load(Ordering::Relaxed)
    }
    pub fn started(&self) {
        let _ = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(1))
            });
    }
    pub fn completed(&self) {
        let _ = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some((n - 1).max(0))
            });
    }
    /// Retain the guard across execution, including cancellation and unwinding.
    #[must_use]
    pub fn enter(&self) -> ActivityGuard {
        self.started();
        ActivityGuard(self.clone())
    }
}
pub struct ActivityGuard(ActivityCount);
impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.0.completed();
    }
}

/// Emit the registration exactly once, then the current live count per heartbeat.
pub struct Messages {
    first: Option<WorkerMessage>,
    count: ActivityCount,
    timer: Interval,
}
impl Messages {
    /// # Errors
    /// Rejects a missing start or an invalid heartbeat interval.
    pub fn new(first: WorkerMessage, count: ActivityCount, period: Duration) -> Result<Self> {
        ensure!(
            matches!(first.message, Some(Payload::Start(_))),
            "expected worker start"
        );
        ensure!(!period.is_zero(), "heartbeat interval must be positive");
        let at = Instant::now()
            .checked_add(period)
            .context("heartbeat interval overflow")?;
        let mut timer = interval_at(at, period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Ok(Self {
            first: Some(first),
            count,
            timer,
        })
    }
}
impl Stream for Messages {
    type Item = WorkerMessage;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        if let Some(start) = self.first.take() {
            return Poll::Ready(Some(start));
        }
        std::task::ready!(self.timer.poll_tick(cx));
        Poll::Ready(Some(WorkerMessage {
            message: Some(Payload::Heartbeat(Heartbeat {
                active_activities_count: self.count.active(),
            })),
        }))
    }
}

/// Temporary registration failures include unstructured preconditions.
pub fn retryable(error: &anyhow::Error) -> bool {
    if let Some(status) = error.downcast_ref::<Status>() {
        return matches!(
            status.code(),
            Code::Cancelled
                | Code::DeadlineExceeded
                | Code::FailedPrecondition
                | Code::Internal
                | Code::ResourceExhausted
                | Code::Unavailable
                | Code::Unknown
        );
    }
    error.is::<std::io::Error>()
}
pub fn replace_channel(error: &anyhow::Error) -> bool {
    error.downcast_ref::<Status>().is_none_or(|status| {
        status.code() == Code::Cancelled
            && status
                .message()
                .to_ascii_lowercase()
                .contains("channel closed")
    })
}
/// Dropping the pending future must end registration. Dropping the transport
/// releases its connection, including when the registration loop is cancelled.
pub trait RegistrationTransport {
    /// # Errors
    /// Preserve the gRPC status or I/O error for retry classification.
    fn register(&mut self, messages: Messages) -> impl Future<Output = Result<()>>;
}

/// Owns the worker and its background registration until joined. Dropping
/// this owner aborts any remaining task. Call [Self::stop] for graceful cleanup.
#[must_use = "dropping the registration aborts its task"]
pub struct Registration {
    worker: Arc<SandboxWorker>,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl Registration {
    /// Access the same filters, credential and activity count used by registration.
    pub fn worker(&self) -> &SandboxWorker {
        &self.worker
    }

    /// The original task remains identifiable until its outcome is collected.
    pub fn task_id(&self) -> Option<tokio::task::Id> {
        self.task.as_ref().map(tokio::task::JoinHandle::id)
    }

    /// Signal registration shutdown and allow up to ten seconds for cleanup.
    /// Returns false on timeout. A later call can join the same task, even if
    /// this wait was cancelled. Returns true if the task has already been joined.
    ///
    /// # Errors
    /// Propagates registration errors and failed task joins.
    pub async fn stop(&mut self) -> Result<bool> {
        let Some(task) = &mut self.task else {
            return Ok(true);
        };
        self.worker.stop.send_replace(true);
        // Borrow the handle so timeout cannot detach a still-running registration.
        let Ok(outcome) = timeout(Duration::from_secs(10), task).await else {
            return Ok(false);
        };
        self.task = None;
        outcome.context("sandbox registration task failed")??;
        Ok(true)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            self.worker.stop.send_replace(true);
            task.abort();
        }
    }
}

pub struct SandboxWorker {
    routing: Routing<AsyncCredential>,
    resource: String,
    filters: WorkItemFilters,
    first: WorkerMessage,
    count: ActivityCount,
    stop: watch::Sender<bool>,
}
impl SandboxWorker {
    /// Snapshot the injected routing, identity and activity set once.
    ///
    /// # Errors
    /// Returns missing settings, audience validation and registration errors.
    pub fn new(
        env: &HashMap<String, String>,
        resource: Option<&str>,
        identity: impl FnOnce(&str) -> Result<AsyncCredential>,
        activities: impl IntoIterator<Item = Activity>,
    ) -> Result<Self> {
        let routing = Routing::from_env(env, resource, identity)?;
        ensure!(routing.secure_channel, "sandbox identity requires TLS");
        let resource = resource
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| routing.scheduler.resource())
            .to_owned();
        let (mut filters, first) = routing.register(activities)?;
        // Registration advertises one name/version pair per activity. The
        // execution subscription accepts only one filter per normalized name.
        let mut positions = HashMap::<String, usize>::new();
        for filter in std::mem::take(&mut filters.activities) {
            let key = crate::worker_options::lower(&filter.name);
            if let Some(&index) = positions.get(&key) {
                let versions = &mut filters.activities[index].versions;
                // An empty list matches every version in either input order.
                if filter.versions.is_empty() {
                    versions.clear();
                } else if !versions.is_empty() {
                    versions.extend(filter.versions);
                }
            } else {
                positions.insert(key, filters.activities.len());
                filters.activities.push(filter);
            }
        }
        let worker = Self {
            routing,
            resource,
            filters,
            first,
            count: ActivityCount::default(),
            stop: watch::channel(false).0,
        };
        worker.execution_options().validate()?;
        Ok(worker)
    }
    /// Register the activities of an already built profile. The sandbox's
    /// injected settings remain authoritative for identity and runtime capacity.
    ///
    /// # Errors
    /// Rejects a different injected profile, invalid settings or empty activities.
    pub fn from_profile(
        env: &HashMap<String, String>,
        resource: Option<&str>,
        identity: impl FnOnce(&str) -> Result<AsyncCredential>,
        profile: &WorkerProfile,
    ) -> Result<Self> {
        ensure!(
            env.get("DTS_WORKER_PROFILE_ID").map(|id| id.trim())
                == Some(profile.worker_profile_id.as_str()),
            "sandbox worker profile does not match injected profile ID"
        );
        Self::new(env, resource, identity, profile.activities.iter().cloned())
    }

    /// Run the standard registration loop on the current Tokio runtime.
    /// Use the returned owner's worker for the execution listener.
    ///
    /// # Errors
    /// Rejects a stopped worker or missing Tokio runtime. The owner reports
    /// errors from the background task when joined.
    pub fn start_registration(self, clock: Clock) -> Result<Registration> {
        self.start_registration_with(move |worker| async move { worker.run(clock).await })
    }

    /// Run a custom registration future with the same shutdown and ownership
    /// semantics. Use [Self::run_with] for a custom stream transport. The
    /// future may perform asynchronous cleanup after the stop signal.
    ///
    /// # Errors
    /// Rejects a stopped worker or missing Tokio runtime.
    pub fn start_registration_with<F>(
        self,
        register: impl FnOnce(Arc<Self>) -> F,
    ) -> Result<Registration>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        ensure!(!*self.stop.borrow(), "sandbox worker already stopped");
        let runtime = tokio::runtime::Handle::try_current()?;
        let worker = Arc::new(self);
        let task = runtime.spawn(register(worker.clone()));
        Ok(Registration {
            worker,
            task: Some(task),
        })
    }

    pub fn activities(&self) -> ActivityCount {
        self.count.clone()
    }
    pub fn stop_signal(&self) -> watch::Sender<bool> {
        self.stop.clone()
    }
    /// Preserve the original resource spelling so the SDK normalizes it only once.
    pub fn execution_options(&self) -> ConnectionOptions<AsyncCredential> {
        let mut options = ConnectionOptions::with_credential(
            &self.routing.endpoint,
            &self.routing.task_hub,
            None,
            self.routing.credential.clone(),
        );
        options.resource_id = self.resource.clone();
        options
    }

    /// Limit the execution channel to the declared activities and capacity.
    ///
    /// # Errors
    /// Returns registry, filter and subscription errors.
    pub fn subscription(&self, registry: Registry<'_>) -> Result<WorkerSubscription> {
        WorkerOptions {
            activities: i64::from(self.routing.max_activities),
            selection: Selection::Explicit(Filters {
                named: self.filters.clone(),
                reject_orchestrations: true,
                reject_entities: true,
                ..Default::default()
            }),
            ..Default::default()
        }
        .prepare(registry)
    }
    /// Open execution with the same identity, activity filters and live count
    /// as the registration loop. Drive deliveries with [super::listener::Listener::step].
    ///
    /// # Errors
    /// Returns registration, connection, handshake or intake errors.
    pub async fn listen(
        &self,
        registry: Registry<'_>,
        clock: Clock,
    ) -> Result<super::listener::Listener> {
        let subscription = self.subscription(registry)?;
        let transport = ManagedTransport::connect(
            self.execution_options(),
            RpcRole::Worker,
            None,
            |_| anyhow::bail!("unresolved sandbox identity"),
            clock,
        )
        .await?;
        let mut listener = transport.listen(subscription, None).await?;
        listener.activity_count = Some(self.activities());
        Ok(listener)
    }
    /// Register with the pinned scheduler. Use the stop signal to deregister.
    ///
    /// # Errors
    /// Returns permanent setup or registration failures.
    pub async fn run(&self, clock: Clock) -> Result<()> {
        self.run_with(
            |worker| {
                let prepared = worker
                    .execution_options()
                    .prepare(None, |_| anyhow::bail!("unresolved sandbox identity"))?;
                let scheduler = prepared.scheduler.scheduler(
                    Role::Client,
                    None,
                    |_| anyhow::bail!("unresolved sandbox identity"),
                    clock.clone(),
                )?;
                let channel = Client::tls_endpoint(scheduler.endpoint())?.connect_lazy();
                Ok(RegistrationChannel {
                    channel,
                    auth: RegistrationAuth::Scheduler(Box::new(scheduler)),
                })
            },
            |upper| {
                let sample = uuid::Uuid::new_v4().as_u128() as u32;
                upper.mul_f64(f64::from(sample) / f64::from(u32::MAX))
            },
        )
        .await
    }
    /// Supply a custom stream transport and a full-jitter delay sampler.
    ///
    /// # Errors
    /// Returns permanent errors and invalid delay samples.
    pub async fn run_with<T: RegistrationTransport>(
        &self,
        mut open: impl FnMut(&Self) -> Result<T>,
        mut jitter: impl FnMut(Duration) -> Duration,
    ) -> Result<()> {
        let mut stopped = self.stop.subscribe();
        let mut connection = None;
        let mut backoff = Backoff::new(1_000_000_000, 30_000_000_000)?;
        while !*stopped.borrow() {
            let attempt = async {
                if connection.is_none() {
                    connection = Some(open(self)?);
                }
                let channel = connection
                    .as_mut()
                    .context("missing registration transport")?;
                channel
                    .register(Messages::new(
                        self.first.clone(),
                        self.count.clone(),
                        Duration::from_secs(2),
                    )?)
                    .await
            };
            let outcome = tokio::select! {
                biased;
                _=stopped.wait_for(|stop|*stop)=>return Ok(()),
                result=attempt=>result,
            };
            if *stopped.borrow() {
                return Ok(());
            }
            match outcome {
                Ok(()) => {
                    backoff.reset();
                    tokio::task::yield_now().await;
                }
                Err(error) => {
                    if replace_channel(&error) {
                        connection.take();
                    }
                    if !retryable(&error) {
                        self.stop.send_replace(true);
                        return Err(error);
                    }
                    let upper = backoff.next_delay();
                    let delay = jitter(upper);
                    ensure!(delay <= upper, "jitter exceeds retry window");
                    tokio::select! {
                        _=stopped.wait_for(|stop|*stop)=>return Ok(()),
                        ()=sleep(delay)=>{}
                    }
                }
            }
        }
        Ok(())
    }
}

impl ManagedTransport {
    /// Open a separately owned profile administration channel.
    ///
    /// # Errors
    /// Requires a live management transport.
    pub fn profiles(&self) -> Result<Profiles> {
        self.require_client()?;
        let channel = self.current()?.0.endpoint.connect_lazy();
        Ok(Profiles {
            owner: self.clone(),
            channel: Arc::new(channel),
        })
    }
    /// Open a dedicated registration channel using this worker's scoped credentials.
    ///
    /// # Errors
    /// Requires a live worker transport.
    pub fn registration_channel(&self) -> Result<RegistrationChannel> {
        ensure!(
            self.role == RpcRole::Worker,
            "registration requires a worker transport"
        );
        Ok(RegistrationChannel {
            channel: self.current()?.0.endpoint.connect_lazy(),
            auth: RegistrationAuth::Managed(self.clone()),
        })
    }
}

async fn ready(channel: &Channel) -> Result<Grpc<Channel>> {
    let mut grpc = Grpc::new(channel.clone());
    grpc.ready()
        .await
        .map_err(|_| Status::unavailable("sandbox channel unavailable"))?;
    Ok(grpc)
}
pub struct Profiles {
    owner: ManagedTransport,
    channel: Arc<Channel>,
}
impl Profiles {
    pub fn channel(&self) -> Weak<Channel> {
        Arc::downgrade(&self.channel)
    }
    /// # Errors
    /// Requires a profile ID. Returns authentication or declaration errors.
    pub async fn declare(&mut self, profile: WorkerProfile) -> Result<()> {
        ensure!(
            !profile.worker_profile_id.trim().is_empty(),
            "missing profile ID"
        );
        self.call(DECLARE, profile).await
    }
    /// # Errors
    /// Requires a profile ID. Returns authentication or removal errors.
    pub async fn remove(&mut self, id: &str) -> Result<()> {
        ensure!(!id.trim().is_empty(), "missing profile ID");
        self.call(
            REMOVE,
            RemoveProfile {
                worker_profile_id: id.into(),
            },
        )
        .await
    }
    async fn call<B: Message + Send + Sync + 'static>(
        &self,
        path: &'static str,
        body: B,
    ) -> Result<()> {
        let generation = self.owner.current()?;
        let request = generation.0.request(body).await?;
        ready(&self.channel)
            .await?
            .unary(
                request,
                PathAndQuery::from_static(path),
                ProstCodec::<B, ()>::new(),
            )
            .await?;
        Ok(())
    }
}
enum RegistrationAuth {
    Managed(ManagedTransport),
    Scheduler(Box<Scheduler<AsyncCredential>>),
}
pub struct RegistrationChannel {
    channel: Channel,
    auth: RegistrationAuth,
}
impl RegistrationTransport for RegistrationChannel {
    async fn register(&mut self, messages: Messages) -> Result<()> {
        let Some(Payload::Start(first)) = messages.first.as_ref().and_then(|v| v.message.as_ref())
        else {
            anyhow::bail!("registration requires an unsent start")
        };
        let request = match &self.auth {
            RegistrationAuth::Managed(owner) => {
                let generation = owner.current()?;
                ensure!(generation.0.hub == first.task_hub, "sandbox hub mismatch");
                generation.0.request(messages).await?
            }
            RegistrationAuth::Scheduler(scheduler) => {
                ensure!(scheduler.hub()? == first.task_hub, "sandbox hub mismatch");
                let mut request = Request::new(messages);
                *request.metadata_mut() = scheduler.metadata().await?;
                request
            }
        };
        ready(&self.channel)
            .await?
            .client_streaming(
                request,
                PathAndQuery::from_static(CONNECT),
                ProstCodec::<WorkerMessage, SessionResult>::new(),
            )
            .await?;
        Ok(())
    }
}
