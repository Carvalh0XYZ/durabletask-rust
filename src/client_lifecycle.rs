//! Python-compatible channel ownership for instance reads and worker streams.
//!
//! Adapted from Microsoft durabletask-python client.py, worker.py and
//! grpc_options.py (MIT). A borrowed connection remains the caller's resource.
//! An owned channel is replaced only for future RPCs. In-flight requests and
//! deliveries hold the generation on which they started.

use crate::{
    Client,
    resilience::{ClientPolicy, ClientRecovery, FailureTracker, StreamEnd, WorkerPolicy},
    wire::{
        self, task_hub_sidecar_service_client::TaskHubSidecarServiceClient as Stub,
        work_item::Request as Work,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::{
    runtime::{Builder, Handle},
    sync::{oneshot, watch},
};
use tonic::{
    Code, Request, Status,
    metadata::{KeyAndValueRef, MetadataMap},
    service::{Interceptor, interceptor::InterceptedService},
    transport::{Channel, Endpoint},
};

/// Opt-in retries for unavailable, idempotent GetInstance calls only.
#[derive(Debug, Clone, Copy)]
pub struct ReadRetry {
    attempts: u32,
    initial: Duration,
    maximum: Duration,
}

impl ReadRetry {
    /// Use seconds for the initial and maximum delay and double between attempts.
    ///
    /// # Errors
    /// Rejects invalid counts, reversed bounds and delays below wire precision.
    pub fn new(attempts: u32, initial: f64, maximum: f64) -> Result<Self> {
        ensure!(attempts >= 2, "max_attempts must be >= 2");
        ensure!(
            initial > 0. && maximum >= initial,
            "invalid retry delay bounds"
        );
        let initial = Duration::try_from_secs_f64(initial)?;
        let maximum = Duration::try_from_secs_f64(maximum)?;
        ensure!(!initial.is_zero(), "gRPC retry duration rounds to zero");
        Ok(Self {
            attempts,
            initial,
            maximum,
        })
    }
    fn config(self) -> Value {
        fn seconds(value: Duration) -> String {
            let fraction = format!("{:09}", value.subsec_nanos());
            let digits = fraction.trim_end_matches('0');
            format!(
                "{}.{}s",
                value.as_secs(),
                if digits.is_empty() { "0" } else { digits }
            )
        }
        json!({"methodConfig":[{"name":[{"service":"TaskHubSidecarService","method":"GetInstance"}],"retryPolicy":{
            "maxAttempts":self.attempts,"initialBackoff":seconds(self.initial),"maxBackoff":seconds(self.maximum),
            "backoffMultiplier":2.0,"retryableStatusCodes":["UNAVAILABLE"]
        }}]})
    }
}

type RequestInterceptor = Arc<dyn Fn(Request<()>) -> Result<Request<()>, Status> + Send + Sync>;

/// Immutable once shared. Metadata is applied before every RPC, including Hello.
#[derive(Clone)]
pub struct ChannelOptions {
    endpoint: Endpoint,
    interceptors: Vec<RequestInterceptor>,
    pub metadata: MetadataMap,
    pub max_receive: Option<usize>,
    pub max_send: Option<usize>,
    pub retry: Option<ReadRetry>,
    pub client_policy: ClientPolicy,
    pub worker_policy: WorkerPolicy,
}

impl ChannelOptions {
    /// The explicit scheme overrides the fallback TLS selection. Secure endpoints
    /// use the SDK's native root certificates.
    ///
    /// # Errors
    /// Rejects unsupported protocols, malformed authorities and TLS setup errors.
    pub fn new(host: Option<&str>, secure: bool) -> Result<Self> {
        let host = host.unwrap_or("localhost:4001");
        let (authority, tls) = if let Some((scheme, authority)) = host.split_once("://") {
            let tls = match scheme.to_ascii_lowercase().as_str() {
                "grpc" | "http" => false,
                "grpcs" | "https" => true,
                _ => bail!("unsupported gRPC scheme"),
            };
            (authority, tls)
        } else {
            (host, secure)
        };
        ensure!(
            !authority.is_empty() && !authority.contains(['@', '/', '?', '#']),
            "invalid gRPC authority"
        );
        let endpoint = if tls {
            Client::tls_endpoint(&format!("https://{authority}"))?
        } else {
            Endpoint::from_shared(format!("http://{authority}"))?
        };
        Ok(Self {
            endpoint,
            interceptors: Vec::new(),
            metadata: MetadataMap::new(),
            max_receive: None,
            max_send: None,
            retry: None,
            client_policy: ClientPolicy::default(),
            worker_policy: WorkerPolicy::default(),
        })
    }
    /// Append an interceptor after static metadata. The same chain runs on replacement channels.
    pub fn add_interceptor(
        &mut self,
        interceptor: impl Fn(Request<()>) -> Result<Request<()>, Status> + Send + Sync + 'static,
    ) {
        self.interceptors.push(Arc::new(interceptor));
    }

    /// The HTTP transport URI after scheme normalization.
    #[must_use]
    pub fn uri(&self) -> String {
        self.endpoint.uri().to_string()
    }

    /// Export equivalent C-core options for a host that constructs its own channel.
    #[must_use]
    pub fn grpc_options(&self) -> Value {
        let mut out = json!({});
        if let Some(limit) = self.max_receive {
            out["grpc.max_receive_message_length"] = json!(limit);
        }
        if let Some(limit) = self.max_send {
            out["grpc.max_send_message_length"] = json!(limit);
        }
        if let Some(retry) = self.retry {
            out["grpc.enable_retries"] = json!(1);
            out["grpc.service_config"] = Value::String(retry.config().to_string());
        }
        out
    }
}

#[derive(Clone)]
struct Headers(Arc<ChannelOptions>);

impl Interceptor for Headers {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        for header in self.0.metadata.iter() {
            match header {
                KeyAndValueRef::Ascii(key, value) => {
                    if !key.as_str().starts_with("grpc-")
                        && !matches!(key.as_str(), "content-type" | "te" | "user-agent")
                    {
                        request.metadata_mut().append(key.clone(), value.clone());
                    }
                }
                KeyAndValueRef::Binary(key, value) => {
                    request
                        .metadata_mut()
                        .append_bin(key.clone(), value.clone());
                }
            }
        }
        for intercept in &self.0.interceptors {
            request = intercept(request)?;
        }
        Ok(request)
    }
}

/// One tonic channel generation. Dropping the last lease releases the stub.
pub struct Connection {
    options: Arc<ChannelOptions>,
    rpc: Stub<InterceptedService<Channel, Headers>>,
}
impl Connection {
    /// Construct a lazy transport on the current Tokio runtime.
    ///
    /// # Errors
    /// Returns an error outside a Tokio runtime.
    pub fn open(options: Arc<ChannelOptions>) -> Result<Arc<Self>> {
        Handle::try_current().context("channel creation requires Tokio")?;
        Ok(Self::create(options))
    }
    fn create(options: Arc<ChannelOptions>) -> Arc<Self> {
        let mut rpc =
            Stub::with_interceptor(options.endpoint.connect_lazy(), Headers(options.clone()));
        if let Some(limit) = options.max_receive {
            rpc = rpc.max_decoding_message_size(limit);
        }
        if let Some(limit) = options.max_send {
            rpc = rpc.max_encoding_message_size(limit);
        }
        Arc::new(Self { options, rpc })
    }
    /// Transport inputs shared unchanged by all generations.
    #[must_use]
    pub fn options(&self) -> &Arc<ChannelOptions> {
        &self.options
    }

    /// Apply this generation's interceptor chain to an extension RPC.
    ///
    /// # Errors
    /// Propagates rejection without sending a request.
    pub fn intercept(&self, request: Request<()>) -> Result<Request<()>, Status> {
        Headers(self.options.clone()).call(request)
    }

    async fn read(&self, id: &str) -> Result<wire::GetInstanceResponse, Status> {
        let mut rpc = self.rpc.clone();
        let mut remaining = self.options.retry.map_or(1, |retry| retry.attempts);
        let mut delay = self
            .options
            .retry
            .map_or(Duration::ZERO, |retry| retry.initial);
        loop {
            let request = Request::new(wire::GetInstanceRequest {
                instance_id: id.into(),
                get_inputs_and_outputs: true,
            });
            match rpc.get_instance(request).await {
                Ok(response) => return Ok(response.into_inner()),
                Err(error) if error.code() == Code::Unavailable && remaining > 1 => {
                    remaining -= 1;
                    tokio::time::sleep(delay).await;
                    if let Some(retry) = self.options.retry {
                        delay = delay.saturating_mul(2).min(retry.maximum);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

struct Retired {
    connection: Arc<Connection>,
    cleanup: tokio::task::JoinHandle<()>,
}
impl Drop for Retired {
    fn drop(&mut self) {
        self.cleanup.abort();
    }
}

struct State {
    current: Option<Arc<Connection>>,
    retired: Vec<Retired>,
    closed: bool,
    recovery: ClientRecovery,
}

/// Lazy client with one synchronized recovery decision per generation.
pub struct AsyncClient {
    options: Arc<ChannelOptions>,
    owned: bool,
    state: Arc<Mutex<State>>,
    clock: Arc<dyn Fn() -> Instant + Send + Sync>,
}
impl AsyncClient {
    /// No runtime is needed until the first channel or read.
    #[must_use]
    pub fn new(options: ChannelOptions) -> Self {
        Self::init(Arc::new(options), None)
    }
    /// Use exactly the supplied channel. The caller owns its runtime and lifetime.
    #[must_use]
    pub fn borrowed(connection: Arc<Connection>) -> Self {
        Self::init(connection.options.clone(), Some(connection))
    }
    fn init(options: Arc<ChannelOptions>, current: Option<Arc<Connection>>) -> Self {
        let owned = current.is_none();
        let recovery = ClientRecovery::new(options.client_policy);
        Self {
            options,
            owned,
            state: Arc::new(Mutex::new(State {
                current,
                retired: Vec::new(),
                closed: false,
                recovery,
            })),
            clock: Arc::new(Instant::now),
        }
    }
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Open on first use, then share the active generation.
    ///
    /// # Errors
    /// Fails after shutdown or if opening without a runtime.
    pub fn channel(&self) -> Result<Arc<Connection>> {
        let mut state = self.state();
        ensure!(!state.closed, "client closed");
        if let Some(current) = &state.current {
            return Ok(current.clone());
        }
        let channel = Connection::open(self.options.clone())?;
        state.current = Some(channel.clone());
        Ok(channel)
    }
    /// Inspect the current generation without opening or keeping it alive.
    #[must_use]
    pub fn current(&self) -> Option<Weak<Connection>> {
        self.state().current.as_ref().map(Arc::downgrade)
    }
    #[must_use]
    pub fn owns_channel(&self) -> bool {
        self.owned
    }
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.state().closed
    }
    #[must_use]
    pub fn retired_count(&self) -> usize {
        self.state().retired.len()
    }

    /// Drop the owned channel and all grace-period leases immediately. A
    /// concurrent request still holds its own lease until it completes.
    pub fn close(&self) {
        if self.owned {
            let mut state = self.state();
            state.closed = true;
            state.current = None;
            state.retired.clear();
        }
    }

    fn retire(&self, state: &mut State, old: Arc<Connection>) {
        let weak = Arc::downgrade(&old);
        let owner = Arc::downgrade(&self.state);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let cleanup = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            if let Some(state) = owner.upgrade() {
                state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .retired
                    .retain(|entry| !Weak::ptr_eq(&weak, &Arc::downgrade(&entry.connection)));
            }
        });
        state.retired.push(Retired {
            connection: old,
            cleanup,
        });
    }

    /// Account for a final extension RPC outcome on the generation used for that RPC.
    /// A stale or borrowed channel cannot replace the active generation.
    ///
    /// # Errors
    /// Preserves the RPC error and rejects calls outside a Tokio runtime.
    pub fn finish_unary<T>(
        &self,
        connection: Arc<Connection>,
        method: &str,
        result: Result<T, Status>,
    ) -> Result<T> {
        Handle::try_current().context("channel recovery requires Tokio")?;
        let now = (self.clock)();
        let mut state = self.state();
        if self.owned
            && state
                .current
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(c, &connection))
        {
            let mut replace = false;
            let answer = state
                .recovery
                .finish(method, result, now, || replace = true);
            if replace {
                state.current = Some(Connection::create(self.options.clone()));
                self.retire(&mut state, connection);
            }
            answer
        } else {
            Ok(result?)
        }
    }

    /// Return the scheduler state when the instance exists. Recreation affects
    /// only subsequent calls. Explicit read retries run before failure tracking.
    ///
    /// # Errors
    /// Preserves the final RPC status or reports a malformed response.
    pub async fn get_instance(&self, id: &str) -> Result<Option<wire::OrchestrationState>> {
        let connection = self.channel()?;
        let result = connection.read(id).await;
        let response =
            self.finish_unary(connection, "/TaskHubSidecarService/GetInstance", result)?;
        if response.exists {
            Ok(Some(
                response
                    .orchestration_state
                    .context("missing orchestration state")?,
            ))
        } else {
            Ok(None)
        }
    }
}

/// Blocking facade for synchronous callers. A dedicated Tokio thread drives
/// transports and retirement timers even between calls.
pub struct BlockingClient {
    inner: AsyncClient,
    handle: Handle,
    driver: Mutex<Option<Driver>>,
}
struct Driver {
    stop: oneshot::Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl BlockingClient {
    /// Create an owned channel immediately.
    ///
    /// # Errors
    /// Propagates runtime and thread startup failures.
    pub fn new(options: ChannelOptions) -> Result<Self> {
        Self::start(AsyncClient::new(options))
    }
    /// Use a monotonic host clock for replacement cooldowns.
    ///
    /// # Errors
    /// Propagates runtime and thread startup failures.
    pub fn with_clock(
        options: ChannelOptions,
        clock: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Result<Self> {
        let mut inner = AsyncClient::new(options);
        inner.clock = Arc::new(clock);
        Self::start(inner)
    }
    /// Borrow a channel whose original runtime will remain active.
    ///
    /// # Errors
    /// Propagates runtime and thread startup failures.
    pub fn borrowed(connection: Arc<Connection>) -> Result<Self> {
        Self::start(AsyncClient::borrowed(connection))
    }
    fn start(inner: AsyncClient) -> Result<Self> {
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let handle = runtime.handle().clone();
        let (stop, done) = oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("durabletask-client".into())
            .spawn(move || {
                let _ = runtime.block_on(done);
            })?;
        let client = Self {
            inner,
            handle,
            driver: Mutex::new(Some(Driver { stop, thread })),
        };
        {
            let _entered = client.handle.enter();
            client.inner.channel()?;
        }
        Ok(client)
    }
    #[must_use]
    pub fn client(&self) -> &AsyncClient {
        &self.inner
    }

    /// Apply the async client's recovery policy on the blocking client's runtime.
    ///
    /// # Errors
    /// Returns the original error or a caller wait timeout.
    pub fn finish_unary<T>(
        &self,
        connection: Arc<Connection>,
        method: &str,
        result: Result<T, Status>,
    ) -> Result<T> {
        let _entered = self.handle.enter();
        self.inner.finish_unary(connection, method, result)
    }

    /// # Errors
    /// Propagates [AsyncClient::get_instance] failures.
    pub fn get_instance(&self, id: &str) -> Result<Option<wire::OrchestrationState>> {
        ensure!(
            Handle::try_current().is_err(),
            "use AsyncClient inside a Tokio runtime"
        );
        ensure!(!self.inner.is_closed(), "client closed");
        self.handle.block_on(self.inner.get_instance(id))
    }
    /// Run a synchronous scope. Close on success, error or unwind.
    pub fn scope<T>(&self, body: impl FnOnce(&Self) -> T) -> T {
        struct Exit<'a>(&'a BlockingClient);
        impl Drop for Exit<'_> {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        let _exit = Exit(self);
        body(self)
    }
    /// Release all owned leases. Further calls on a borrowed client are valid.
    pub fn close(&self) {
        self.inner.close();
        if self.inner.owns_channel() {
            self.stop_driver();
        }
    }

    fn stop_driver(&self) {
        let driver = self
            .driver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(driver) = driver {
            let _ = driver.stop.send(());
            if driver.thread.thread().id() != std::thread::current().id() {
                let _ = driver.thread.join();
            }
        }
    }
}
impl Drop for BlockingClient {
    fn drop(&mut self) {
        self.inner.close();
        self.stop_driver();
    }
}

struct Intake {
    stream: tonic::Streaming<wire::WorkItem>,
    reset: watch::Sender<bool>,
    signal: watch::Receiver<bool>,
}

/// Listener for one subscription. Dropping it releases intake without closing
/// the channels still needed by admitted [Delivery] values.
pub struct Worker {
    connection: Arc<Connection>,
    owned: bool,
    subscription: wire::GetWorkItemsRequest,
    intake: Option<Intake>,
    failures: FailureTracker,
    attempt: u32,
}
impl Worker {
    /// Build a supervisor on the current Tokio runtime.
    ///
    /// # Errors
    /// Returns [Connection::open] errors.
    pub fn owned(options: ChannelOptions, subscription: wire::GetWorkItemsRequest) -> Result<Self> {
        Ok(Self::init(
            Connection::open(Arc::new(options))?,
            subscription,
            true,
        ))
    }
    /// Recreate streams but never replace this externally managed channel.
    #[must_use]
    pub fn borrowed(connection: Arc<Connection>, subscription: wire::GetWorkItemsRequest) -> Self {
        Self::init(connection, subscription, false)
    }
    fn init(
        connection: Arc<Connection>,
        subscription: wire::GetWorkItemsRequest,
        owned: bool,
    ) -> Self {
        let failures = FailureTracker::new(connection.options.worker_policy.threshold());
        Self {
            connection,
            owned,
            subscription,
            intake: None,
            failures,
            attempt: 0,
        }
    }
    #[must_use]
    pub fn policy(&self) -> WorkerPolicy {
        self.connection.options.worker_policy
    }
    #[must_use]
    pub fn channel(&self) -> &Arc<Connection> {
        &self.connection
    }
    #[must_use]
    pub fn owns_channel(&self) -> bool {
        self.owned
    }

    async fn open(&self) -> Result<Intake> {
        let mut rpc = self.connection.rpc.clone();
        let mut hello = Request::new(());
        hello.set_timeout(self.policy().hello_timeout());
        tokio::time::timeout(self.policy().hello_timeout(), rpc.hello(hello))
            .await
            .map_err(|_| tonic::Status::unavailable("worker Hello timed out"))??;
        let request = Request::new(self.subscription.clone());
        let stream = crate::worker::receive(self.policy(), rpc.get_work_items(request))
            .await?
            .into_inner();
        let (reset, signal) = watch::channel(false);
        Ok(Intake {
            stream,
            reset,
            signal,
        })
    }
    async fn read(&mut self) -> Result<Option<Delivery>> {
        let policy = self.policy();
        if self.intake.is_none() {
            self.intake = Some(self.open().await?);
        }
        let intake = self.intake.as_mut().context("missing work stream")?;
        loop {
            let next = tokio::select! {
                biased;
                _ = intake.signal.wait_for(|reset| *reset) => return Ok(None),
                message = crate::worker::receive(policy, intake.stream.message()) => message?,
            };
            let Some(item) = next else { return Ok(None) };
            self.failures.record_success();
            self.attempt = 0;
            if matches!(item.request, Some(Work::HealthPing(_))) {
                continue;
            }
            return Ok(Some(Delivery {
                connection: self.connection.clone(),
                reset: intake.reset.clone(),
                item,
            }));
        }
    }

    /// Receive a non-ping delivery. None signals a clean stream end or a reset
    /// requested by a settlement. The next call opens a new stream.
    ///
    /// # Errors
    /// Returns the original setup or stream error after invalidating failed intake.
    pub async fn receive(&mut self) -> Result<Option<Delivery>> {
        let outcome = self.read().await;
        let replace = match &outcome {
            Ok(Some(_)) => return outcome,
            Ok(None) => true,
            Err(error)
                if error.downcast_ref::<StreamEnd>() == Some(&StreamEnd::SilentDisconnect) =>
            {
                self.failures.record_failure()
            }
            Err(error) => error
                .downcast_ref::<Status>()
                .is_some_and(|s| self.failures.record_worker_error(s.code())),
        };
        self.intake = None;
        if self.owned && replace {
            self.connection = Connection::create(self.connection.options.clone());
            self.failures.record_success();
        }
        outcome
    }

    /// Reconnect until the next delivery. Sample uniformly in [0, 1]. Supply
    /// `tokio::time::sleep` for normal backoff or a host-managed wait future.
    /// To stop, cancel this receive and drain any outstanding deliveries.
    ///
    /// # Errors
    /// Rejects an invalid jitter sample or a non-retryable subscription error.
    pub async fn next_with<F: Future<Output = ()>>(
        &mut self,
        mut sample: impl FnMut() -> f64,
        mut wait: impl FnMut(Duration) -> F,
    ) -> Result<Delivery> {
        loop {
            match self.receive().await {
                Ok(Some(delivery)) => return Ok(delivery),
                Ok(None) => continue,
                Err(error) => {
                    if error.downcast_ref::<Status>().is_some_and(|status| {
                        matches!(status.code(), Code::InvalidArgument | Code::Unimplemented)
                    }) {
                        return Err(error);
                    }
                    self.attempt = self.attempt.saturating_add(1);
                    wait(self.policy().jitter(self.attempt, sample())?).await;
                }
            }
        }
    }
}

/// One admitted work item. Consuming settlement methods prevent a second
/// outcome. Each item carries only its own stream's reset signal.
#[must_use = "a delivery holds an unsettled work item"]
pub struct Delivery {
    item: wire::WorkItem,
    connection: Arc<Connection>,
    reset: watch::Sender<bool>,
}
impl Delivery {
    #[must_use]
    pub fn channel(&self) -> &Arc<Connection> {
        &self.connection
    }
    #[must_use]
    pub fn item(&self) -> &wire::WorkItem {
        &self.item
    }
    /// Observe an uncertain settlement even if the listener has already reconnected.
    #[must_use]
    pub fn reset_signal(&self) -> watch::Receiver<bool> {
        self.reset.subscribe()
    }

    fn confirmed<T>(&self, outcome: Result<tonic::Response<T>, Status>) -> Result<()> {
        if let Err(error) = outcome {
            self.reset.send_replace(true);
            return Err(error.into());
        }
        Ok(())
    }
    /// Execute an activity and submit its result over the original channel.
    ///
    /// Handler errors complete the activity with failure details. To cancel
    /// before execution, use [Self::abandon_activity] instead.
    ///
    /// # Errors
    /// Returns invalid delivery and acknowledgement errors.
    pub async fn activity(
        self,
        run: impl FnOnce(&wire::ActivityRequest) -> Result<Option<String>>,
    ) -> Result<()> {
        let Some(Work::ActivityRequest(req)) = &self.item.request else {
            self.reset.send_replace(true);
            bail!("expected an activity")
        };
        let Some(instance) = &req.orchestration_instance else {
            self.reset.send_replace(true);
            bail!("missing activity instance")
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(req)))
            .unwrap_or_else(|_| Err(anyhow::anyhow!("activity handler panicked")));
        let (result, failure_details) = match outcome {
            Ok(value) => (value, None),
            Err(error) => (
                None,
                Some(crate::failure_properties::from_error(&error, |_| {
                    Default::default()
                })),
            ),
        };
        let response = wire::ActivityResponse {
            instance_id: instance.instance_id.clone(),
            task_id: req.task_id,
            result,
            failure_details,
            completion_token: self.item.completion_token.clone(),
        };
        let result = self
            .connection
            .rpc
            .clone()
            .complete_activity_task(Request::new(response))
            .await;
        self.confirmed(result)
    }
    /// Commit an orchestration decision with the original identity and token.
    ///
    /// # Errors
    /// Returns a delivery mismatch or the uncertain acknowledgement status.
    pub async fn complete_orchestration(
        self,
        mut response: wire::OrchestratorResponse,
    ) -> Result<()> {
        let Some(Work::OrchestratorRequest(req)) = &self.item.request else {
            bail!("expected an orchestration")
        };
        response.instance_id.clone_from(&req.instance_id);
        response
            .completion_token
            .clone_from(&self.item.completion_token);
        let result = self
            .connection
            .rpc
            .clone()
            .complete_orchestrator_task(Request::new(response))
            .await;
        self.confirmed(result)
    }
    /// Abandon this orchestration without submitting a completion.
    ///
    /// # Errors
    /// Returns a delivery mismatch or the uncertain acknowledgement status.
    pub async fn abandon_orchestration(self) -> Result<()> {
        ensure!(
            matches!(self.item.request, Some(Work::OrchestratorRequest(_))),
            "expected an orchestration"
        );
        let request = wire::AbandonOrchestrationTaskRequest {
            completion_token: self.item.completion_token.clone(),
        };
        let result = self
            .connection
            .rpc
            .clone()
            .abandon_task_orchestrator_work_item(Request::new(request))
            .await;
        self.confirmed(result)
    }
}

/// Restartable background worker for one registered activity, with one
/// execution thread and one queued delivery. Stop with the returned handle,
/// then join before restarting. A handler error abandons the original lease.
pub struct ActivityRunner {
    options: ChannelOptions,
    name: String,
    active: Option<(
        crate::worker_drain::WorkerHandle,
        std::thread::JoinHandle<Result<()>>,
    )>,
}
impl ActivityRunner {
    /// # Errors
    /// Requires one exact activity name.
    pub fn new(options: ChannelOptions, name: &str) -> Result<Self> {
        ensure!(
            crate::worker::exact(name),
            "expected an exact activity name"
        );
        Ok(Self {
            options,
            name: name.into(),
            active: None,
        })
    }

    /// Start a fresh event loop, blocking pool and stop signal.
    ///
    /// # Errors
    /// Rejects an unjoined previous run and reports thread creation errors.
    pub fn start(
        &mut self,
        handler: impl Fn(&wire::ActivityRequest) -> Result<Option<String>> + Send + Sync + 'static,
    ) -> Result<crate::worker_drain::WorkerHandle> {
        ensure!(self.active.is_none(), "join the previous worker first");
        let options = self.options.clone();
        let name = self.name.clone();
        let (run, handle) = crate::worker_drain::worker_run();
        let thread = std::thread::Builder::new()
            .name("durabletask-activity".into())
            .spawn(move || {
                let runtime = Builder::new_current_thread()
                    .max_blocking_threads(1)
                    .enable_all()
                    .build()?;
                let result = runtime.block_on(Self::listen(options, name, &run, handler));
                drop(runtime);
                run.finish(result)
            })?;
        self.active = Some((handle.clone(), thread));
        Ok(handle)
    }

    async fn listen(
        options: ChannelOptions,
        name: String,
        run: &crate::worker_drain::WorkerRun,
        handler: impl Fn(&wire::ActivityRequest) -> Result<Option<String>> + Send + Sync + 'static,
    ) -> Result<()> {
        let filters = wire::WorkItemFilters::from_registry(
            &[crate::worker::REJECT_ALL],
            &[&name],
            &[crate::worker::REJECT_ALL],
            None,
        )?;
        let subscription = wire::GetWorkItemsRequest {
            max_concurrent_activity_work_items: 1,
            work_item_filters: Some(filters),
            ..Default::default()
        };
        let mut worker = Worker::owned(options, subscription)?;
        let mut intake = run.intake();
        let (send, mut queue) = tokio::sync::mpsc::channel::<Delivery>(1);
        let producer = async move {
            let sample = || f64::from(uuid::Uuid::new_v4().as_fields().0) / f64::from(u32::MAX);
            while let Some(delivery) = intake
                .accept(worker.next_with(sample, tokio::time::sleep))
                .await?
            {
                ensure!(
                    matches!(delivery.item.request.as_ref(), Some(Work::ActivityRequest(req)) if req.name == name),
                    "unregistered work item"
                );
                if send.send(delivery).await.is_err() {
                    break;
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let consumer = async move {
            let handler = Arc::new(handler);
            let mut first_error = None;
            while let Some(delivery) = queue.recv().await {
                let handler = handler.clone();
                let Some(Work::ActivityRequest(request)) = &delivery.item.request else {
                    bail!("expected an activity")
                };
                let request = request.clone();
                let outcome = tokio::task::spawn_blocking(move || handler(&request)).await;
                let settled = match outcome {
                    Ok(result) => delivery.activity(|_| result).await,
                    Err(error) if error.is_cancelled() => delivery.abandon_activity().await,
                    Err(_) => {
                        delivery
                            .activity(|_| bail!("activity handler panicked"))
                            .await
                    }
                };
                if let Err(error) = settled {
                    first_error.get_or_insert(error);
                }
            }
            first_error.map_or(Ok(()), Err)
        };
        let (intake, drain) = tokio::join!(producer, consumer);
        intake.and(drain)
    }

    /// Stop intake and wait for all admitted deliveries and the runtime to finish.
    ///
    /// # Errors
    /// Reports an execution thread panic, intake error or uncertain settlement.
    pub fn join(&mut self) -> Result<()> {
        if let Some((handle, thread)) = self.active.take() {
            handle.stop();
            return thread
                .join()
                .map_err(|_| anyhow::anyhow!("activity worker panicked"))?;
        }
        Ok(())
    }
}
impl Drop for ActivityRunner {
    fn drop(&mut self) {
        if let Some((handle, _)) = &self.active {
            handle.stop();
        }
    }
}
impl Delivery {
    /// Release a cancelled activity for redelivery.
    ///
    /// # Errors
    /// Returns a delivery mismatch or uncertain acknowledgement.
    pub async fn abandon_activity(self) -> Result<()> {
        ensure!(
            matches!(self.item.request, Some(Work::ActivityRequest(_))),
            "expected an activity"
        );
        let request = wire::AbandonActivityTaskRequest {
            completion_token: self.item.completion_token.clone(),
        };
        let result = self
            .connection
            .rpc
            .clone()
            .abandon_task_activity_work_item(Request::new(request))
            .await;
        self.confirmed(result)
    }
}
