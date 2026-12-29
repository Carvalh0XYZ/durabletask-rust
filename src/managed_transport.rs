//! Role-scoped scheduler transports. Clones share recovery state. In-flight RPCs
//! retain the channel they started on, even after a replacement.
mod affinity;
mod connector;
mod stream;
use affinity::SchedulerCookies;
pub use connector::PreparedConnector;
pub use stream::ManagedStream;
#[cfg(feature = "managed-proof")]
pub mod identity;
pub mod listener;
pub mod sandbox;
use crate::{
    Client, ClientError, Purge, PurgeResult,
    connection_options::{ConnectionOptions, CredentialSpec, Limits},
    dispatch_recovery::{self, Exception, Settlement},
    managed_options::{RpcRole, default_worker_id},
    payload::{AsyncPayloadStore, PayloadCodec},
    python_codec::DataConverter,
    resilience::{ClientPolicy, FailureTracker, WorkerPolicy, client_transport_failure},
    resource_id::{AsyncCredential, Clock},
    tracing::Tracer,
    wire::{task_hub_sidecar_service_client::TaskHubSidecarServiceClient, *},
};
use anyhow::{Context, Result, ensure};
use prost::Message;
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::watch,
    time::{Instant, sleep, timeout},
};
use tonic::{
    Code, Request, Response, Status, Streaming,
    metadata::{AsciiMetadataKey, AsciiMetadataValue},
};

/// Each interceptor supplies one application metadata field. SDK identity, credentials
/// and gRPC control headers cannot be replaced.
pub type Interceptor =
    Arc<dyn Fn(&str) -> Result<(AsciiMetadataKey, AsciiMetadataValue)> + Send + Sync>;
pub type PropertiesProvider = Arc<dyn Fn(&Exception) -> Result<Value> + Send + Sync>;
/// Choose whether to adopt a pending channel or retain the current connection.
pub type Reconnect = Arc<
    dyn Fn(Replacement) -> std::pin::Pin<Box<dyn Future<Output = ReplacementDecision> + Send>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
pub struct StartDefaults {
    pub version: Option<String>,
    pub converter: Option<Arc<dyn DataConverter<Value> + Send + Sync>>,
}

type ResolveFuture = std::pin::Pin<Box<dyn Future<Output = Result<OrchestrationState>> + Send>>;
/// Resolve externalized orchestration metadata with an SDK payload codec.
#[derive(Clone)]
pub struct PayloadResolver(Arc<dyn Fn(OrchestrationState) -> ResolveFuture + Send + Sync>);
impl PayloadResolver {
    /// # Errors
    /// Returns invalid payload limits or unsupported store configuration.
    pub fn new<S: AsyncPayloadStore + 'static>(
        store: Arc<S>,
        threshold: usize,
        maximum: usize,
    ) -> Result<Self> {
        let (threshold, maximum) =
            PayloadCodec::new(Some(store.as_ref()), threshold, maximum)?.limits();
        Ok(Self(Arc::new(move |mut state| {
            let store = store.clone();
            Box::pin(async move {
                PayloadCodec::new(Some(store.as_ref()), threshold, maximum)?
                    .hydrate_async(&mut state)
                    .await?;
                Ok(state)
            })
        })))
    }
}

/// Managed connection behavior. Scheduler start defaults take precedence over
/// trailing client defaults. A worker policy overrides the scheduler Hello timeout.
#[derive(Clone, Default)]
pub struct TransportOptions {
    /// Absolute caller deadline covering both connection establishment and Hello.
    pub deadline: Option<Instant>,
    pub client_policy: Option<Arc<ClientPolicy>>,
    pub worker_policy: Option<Arc<WorkerPolicy>>,
    pub properties: Option<PropertiesProvider>,
    pub scheduler: StartDefaults,
    pub trailing: StartDefaults,
    pub tracer: Option<Tracer>,
    /// Resolve stored metadata on payload-enabled fetches.
    pub resolver: Option<PayloadResolver>,
    pub unary: Vec<Option<Interceptor>>,
    pub stream: Vec<Option<Interceptor>>,
    /// Optionally defer publication of a fresh, identically scoped client channel.
    pub reconnect: Option<Reconnect>,
}
impl TransportOptions {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.unary.iter().all(Option::is_some),
            "unary interceptors cannot contain empty entries"
        );
        ensure!(
            self.stream.iter().all(Option::is_some),
            "stream interceptors cannot contain empty entries"
        );
        Ok(())
    }
    fn intercept<T>(&self, method: &str, req: &mut Request<T>) -> Result<()> {
        let hooks = if matches!(method, "StreamInstanceHistory" | "GetWorkItems") {
            &self.stream
        } else {
            &self.unary
        };
        for hook in hooks.iter().flatten() {
            let (key, value) = hook(method)?;
            ensure!(
                key.as_str().starts_with("x-") && key.as_str() != "x-user-agent",
                "expected an application x- metadata field"
            );
            req.metadata_mut().append(key, value);
        }
        Ok(())
    }
    fn encode(&self, input: Option<Value>) -> Result<Option<String>> {
        match self
            .scheduler
            .converter
            .as_ref()
            .or(self.trailing.converter.as_ref())
        {
            Some(converter) => converter.serialize(input.as_ref()),
            None => Ok(input.map(|v| v.to_string())),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReplacementDecision {
    KeepCurrent,
    Replace,
}

/// A pending channel inherits its endpoint, credentials, metadata and limits.
/// Only the SDK can install it on the transport that created it.
pub struct Replacement {
    candidate: Weak<ChannelGeneration>,
    shutdown: watch::Receiver<bool>,
}
impl Replacement {
    pub fn candidate(&self) -> Weak<ChannelGeneration> {
        self.candidate.clone()
    }
    pub async fn cancelled(&mut self) {
        let _ = self.shutdown.wait_for(|closed| *closed).await;
    }
}

const SAFE_METHODS: [&str; 9] = [
    "Hello",
    "GetInstance",
    "WaitForInstanceStart",
    "WaitForInstanceCompletion",
    "QueryInstances",
    "ListInstanceIds",
    "StreamInstanceHistory",
    "GetEntity",
    "QueryEntities",
];
const ATTEMPTS: usize = 5;
const INITIAL: Duration = Duration::from_millis(50);
const MAXIMUM: Duration = Duration::from_millis(250);
const MULTIPLIER: u32 = 2;

/// Export the client read policy for gRPC implementations that accept a service config.
pub fn retry_service_config() -> Value {
    let names =
        SAFE_METHODS.map(|method| json!({"service":"TaskHubSidecarService","method":method}));
    json!({"methodConfig":[{"name":names,"retryPolicy":{
        "maxAttempts":ATTEMPTS,"initialBackoff":format!("{:.3}s",INITIAL.as_secs_f64()),
        "maxBackoff":format!("{:.3}s",MAXIMUM.as_secs_f64()),"backoffMultiplier":f64::from(MULTIPLIER),
        "retryableStatusCodes":["UNAVAILABLE"]
    }}]})
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstanceRead {
    Get,
    WaitForStart,
    WaitForCompletion,
}

/// A weak reference to this object can observe retirement without keeping a connection alive.
pub struct ChannelGeneration(Client, Arc<PreparedConnector<AsyncCredential>>, Clock);
struct PendingReplacement(watch::Sender<bool>);
impl Drop for PendingReplacement {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}
struct State {
    listener: Option<Weak<listener::Slot>>,
    recovering: watch::Sender<bool>,
    shutdown: watch::Sender<bool>,
    current: Option<Arc<ChannelGeneration>>,
    failures: FailureTracker,
    policy: Arc<ClientPolicy>,
    replaced: Option<Instant>,
}
#[derive(Clone)]
pub struct ManagedTransport {
    role: RpcRole,
    cookies: Option<SchedulerCookies>,
    state: Arc<Mutex<State>>,
    settings: Arc<TransportOptions>,
}

fn status_error(mut status: Status) -> anyhow::Error {
    // Tonic uses OutOfRange for codec size violations. Preserve application
    // OutOfRange statuses and the original trailers on size failures.
    if status.code() == Code::OutOfRange
        && [
            "Error, decoded message length too large: found ",
            "Error, encoded message length too large: found ",
        ]
        .iter()
        .any(|prefix| status.message().starts_with(prefix))
    {
        status = Status::with_details_and_metadata(
            Code::ResourceExhausted,
            status.message(),
            status.details().to_vec().into(),
            status.metadata().clone(),
        );
    }
    status.into()
}

impl ManagedTransport {
    /// Validate scheduler options, establish one role and require a successful Hello.
    ///
    /// # Errors
    /// Returns validation, provider, connection or handshake errors.
    pub async fn connect(
        options: ConnectionOptions<AsyncCredential>,
        role: RpcRole,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
    ) -> Result<Self> {
        Self::connect_with(
            options,
            role,
            region,
            factory,
            clock,
            TransportOptions::default(),
        )
        .await
    }

    /// Connect with shared policies, metadata and start defaults.
    ///
    /// # Errors
    /// Returns validation, provider, connection and handshake failures.
    pub async fn connect_with(
        options: ConnectionOptions<AsyncCredential>,
        role: RpcRole,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
        settings: TransportOptions,
    ) -> Result<Self> {
        options.validate()?;
        settings.validate()?;
        Self::open(
            role,
            || PreparedConnector::prepare(&options, role, region, factory).map(Arc::new),
            clock,
            Arc::new(settings),
        )
        .await
    }

    async fn open(
        role: RpcRole,
        prepare: impl FnOnce() -> Result<Arc<PreparedConnector<AsyncCredential>>>,
        clock: Clock,
        settings: Arc<TransportOptions>,
    ) -> Result<Self> {
        Self::open_with_affinity(role, prepare, clock, settings, None).await
    }

    async fn open_with_affinity(
        role: RpcRole,
        prepare: impl FnOnce() -> Result<Arc<PreparedConnector<AsyncCredential>>>,
        clock: Clock,
        settings: Arc<TransportOptions>,
        previous: Option<SchedulerCookies>,
    ) -> Result<Self> {
        let label = match role {
            RpcRole::Client => "DTS client",
            RpcRole::Worker => "DTS worker",
        };
        let deadline_error = || {
            anyhow::Error::new(Status::deadline_exceeded("Hello timeout"))
                .context(format!("{label} Hello failed (DeadlineExceeded)"))
        };
        if settings.deadline.is_some_and(|at| at <= Instant::now()) {
            return Err(deadline_error());
        }
        let connector = prepare()?;
        let policy = settings
            .client_policy
            .clone()
            .unwrap_or_else(|| Arc::new(connector.limits().recovery));
        let mut budget = connector.limits().hello_timeout;
        if role == RpcRole::Worker
            && let Some(worker) = &settings.worker_policy
        {
            budget = worker.hello_timeout();
        }
        if budget.is_zero() {
            budget = Limits::default().hello_timeout;
        }
        let connect = connector.connect(clock.clone());
        let mut client = if let Some(at) = settings.deadline {
            if at <= Instant::now() {
                return Err(deadline_error());
            }
            tokio::time::timeout_at(at, connect)
                .await
                .map_err(|_| deadline_error())??
        } else {
            connect.await?
        };
        if let Some(tracer) = &settings.tracer {
            client.set_tracer(tracer.clone());
        }
        if let Some(at) = settings.deadline {
            budget = budget.min(at.saturating_duration_since(Instant::now()));
        }
        if budget.is_zero() {
            return Err(deadline_error());
        }
        // Only a successful SDK dial can establish an affinity origin.
        // Clones and channel replacements share this logical owner's jar.
        let cookies = match connector.verified_origin() {
            None => None,
            Some(origin) => Some(match previous {
                Some(jar) => jar,
                None => SchedulerCookies::new(&origin.to_string(), None, clock.clone())?,
            }),
        };
        let transport = Self {
            cookies,
            role,
            settings,
            state: Arc::new(Mutex::new(State {
                listener: None,
                current: Some(Arc::new(ChannelGeneration(client, connector, clock))),
                failures: FailureTracker::new(policy.threshold()),
                policy,
                replaced: None,
                recovering: watch::channel(false).0,
                shutdown: watch::channel(false).0,
            })),
        };
        let generation = transport.current()?;
        let hello = transport.dispatch(&generation, "Hello", (), async |c, req| {
            c.rpc.hello(req).await
        });
        timeout(budget, hello)
            .await
            .map_err(|_| deadline_error())?
            .map_err(|error| match error.downcast_ref::<Status>() {
                Some(status) => {
                    let code = status.code();
                    error.context(format!("{label} Hello failed ({code:?})"))
                }
                None => error.context(format!("{label} Hello failed")),
            })?;
        Ok(transport)
    }
    fn current(&self) -> Result<Arc<ChannelGeneration>> {
        self.state
            .lock()
            .unwrap()
            .current
            .clone()
            .context("managed transport closed")
    }
    pub fn channel(&self) -> Weak<ChannelGeneration> {
        self.state
            .lock()
            .unwrap()
            .current
            .as_ref()
            .map(Arc::downgrade)
            .unwrap_or_default()
    }
    pub fn client_policy(&self) -> Arc<ClientPolicy> {
        self.state.lock().unwrap().policy.clone()
    }

    /// Wait for any pending replacement decision to settle.
    pub async fn wait_for_recovery(&self) {
        let mut pending = self.state.lock().unwrap().recovering.subscribe();
        let _ = pending.wait_for(|active| !*active).await;
    }
    /// Stop new calls on all clones. Existing calls retain their channel leases.
    pub async fn close(&self) {
        let listener = {
            let mut state = self.state.lock().unwrap();
            state.current.take();
            state.shutdown.send_replace(true);
            state.listener.as_ref().and_then(Weak::upgrade)
        };
        if let Some(listener) = listener {
            listener.stop().await;
        }
        self.wait_for_recovery().await;
    }
    pub fn consecutive_failures(&self) -> u32 {
        self.state.lock().unwrap().failures.consecutive_failures()
    }
    pub fn send_limit(&self) -> Option<NonZeroUsize> {
        self.current()
            .ok()?
            .0
            .message_limits
            .and_then(|(_, send)| NonZeroUsize::new(send))
    }
    fn require_client(&self) -> Result<()> {
        ensure!(
            self.role == RpcRole::Client,
            "management requires a client channel"
        );
        Ok(())
    }

    fn record(&self, generation: &Arc<ChannelGeneration>, method: &str, code: Code) {
        if self.role != RpcRole::Client || method == "Hello" {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if !state
            .current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(generation, current))
        {
            return;
        }
        if !client_transport_failure(&format!("/TaskHubSidecarService/{method}"), code) {
            if !matches!(code, Code::Cancelled | Code::DeadlineExceeded) {
                state.failures.record_success();
            }
            return;
        }
        if !state.failures.record_failure()
            || *state.recovering.borrow()
            || state
                .replaced
                .is_some_and(|last| last.elapsed() < state.policy.min_recreate_interval())
        {
            return;
        }
        // Keep the live channel if the next one cannot be prepared.
        let Ok(candidate) = generation.redial() else {
            return;
        };
        let Some(decide) = self.settings.reconnect.clone() else {
            state.current = Some(candidate);
            state.replaced = Some(Instant::now());
            state.failures.record_success();
            return;
        };
        state.recovering.send_replace(true);
        let mut shutdown = state.shutdown.subscribe();
        let attempt = Replacement {
            candidate: Arc::downgrade(&candidate),
            shutdown: shutdown.clone(),
        };
        let shared = Arc::downgrade(&self.state);
        let pending = PendingReplacement(state.recovering.clone());
        tokio::spawn(async move {
            let _pending = pending;
            let replacement = candidate;
            let decision = tokio::select! {
                biased;
                decision=decide(attempt)=>decision,
                _=shutdown.wait_for(|closed|*closed)=>return,
            };
            if let Some(shared) = shared.upgrade() {
                let mut state = shared.lock().unwrap();
                if state.current.is_some() {
                    if decision == ReplacementDecision::Replace {
                        state.current = Some(replacement);
                    }
                    state.replaced = Some(Instant::now());
                    state.failures.record_success();
                }
            }
        });
    }

    // Authenticate every attempt. Only the final RPC outcome affects channel health.
    // A stream opening with headers is committed and is never replayed.
    async fn dispatch<B: Message + Clone, T>(
        &self,
        generation: &Arc<ChannelGeneration>,
        method: &str,
        body: B,
        call: impl AsyncFnMut(&mut Client, Request<B>) -> Result<Response<T>, Status>,
    ) -> Result<T> {
        self.dispatch_with_cookie(generation, method, body, None, call)
            .await
            .map(Response::into_inner)
    }

    async fn dispatch_stream<B: Message + Clone, T>(
        &self,
        generation: &Arc<ChannelGeneration>,
        method: &str,
        body: B,
        call: impl AsyncFnMut(&mut Client, Request<B>) -> Result<Response<Streaming<T>>, Status>,
    ) -> Result<ManagedStream<T>> {
        self.dispatch_with_cookie(generation, method, body, None, call)
            .await
            .map(ManagedStream::new)
    }

    async fn invoke<B, T>(
        &self,
        generation: &ChannelGeneration,
        method: &str,
        request: Request<B>,
        call: impl AsyncFnOnce(Request<B>) -> Result<Response<T>, Status>,
    ) -> Result<Response<T>, Status> {
        if let Some(jar) = &self.cookies {
            let origin = generation.1.verified_origin();
            jar.sdk_rpc(origin.as_ref(), method, request, call).await
        } else {
            call(request).await
        }
    }

    async fn dispatch_with_cookie<B: Message + Clone, T>(
        &self,
        generation: &Arc<ChannelGeneration>,
        method: &str,
        body: B,
        mut cookie: Option<&mut (dyn FnMut() -> Result<String> + Send)>,
        mut call: impl AsyncFnMut(&mut Client, Request<B>) -> Result<Response<T>, Status>,
    ) -> Result<Response<T>> {
        let mut client = generation.0.clone();
        if let Some((_, limit)) = client.message_limits
            && limit != 0
            && body.encoded_len() > limit
        {
            return Err(Status::resource_exhausted("encoded message exceeds send limit").into());
        }
        let mut remaining = if self.role == RpcRole::Client && SAFE_METHODS.contains(&method) {
            ATTEMPTS
        } else {
            1
        };
        let mut delay = INITIAL;
        loop {
            let mut request = client.request(body.clone()).await?;
            self.settings.intercept(method, &mut request)?;
            if let Some(provider) = cookie.as_mut() {
                if !generation
                    .1
                    .verified_origin()
                    .is_some_and(|uri| uri.scheme_str() == Some("https"))
                {
                    return Err(Status::unauthenticated("cookie credentials require TLS").into());
                }
                let supplied = provider()?;
                if !supplied.is_empty() {
                    let mut value: AsciiMetadataValue = supplied.parse()?;
                    value.set_sensitive(true);
                    request.metadata_mut().append("cookie", value);
                }
            }
            let result = self
                .invoke(generation, method, request, async |request| {
                    call(&mut client, request).await
                })
                .await;
            match result {
                Ok(response) => return Ok(response),
                Err(error) if error.code() == Code::Unavailable && remaining > 1 => {
                    remaining -= 1;
                    sleep(delay).await;
                    delay = (delay * MULTIPLIER).min(MAXIMUM);
                }
                Err(error) => {
                    self.record(generation, method, error.code());
                    return Err(status_error(error));
                }
            }
        }
    }
    /// Read or long-poll a single instance, preserving the service's existence flag.
    ///
    /// # Errors
    /// Returns role, authentication and RPC errors.
    pub async fn read(
        &self,
        kind: InstanceRead,
        body: GetInstanceRequest,
    ) -> Result<GetInstanceResponse> {
        self.read_inner(kind, body, None).await
    }

    /// Evaluate the cookie provider once per read attempt, including retries.
    /// An empty string leaves the scheduler cookies unchanged for this attempt.
    /// Never call it on plaintext or persist its value on the channel.
    ///
    /// # Errors
    /// Rejects insecure transports before invoking the provider. Returns provider,
    /// metadata and normal read errors.
    pub async fn read_with_cookie(
        &self,
        kind: InstanceRead,
        body: GetInstanceRequest,
        mut provider: impl FnMut() -> Result<String> + Send,
    ) -> Result<GetInstanceResponse> {
        self.read_inner(kind, body, Some(&mut provider)).await
    }
    async fn read_inner(
        &self,
        kind: InstanceRead,
        body: GetInstanceRequest,
        cookie: Option<&mut (dyn FnMut() -> Result<String> + Send)>,
    ) -> Result<GetInstanceResponse> {
        self.require_client()?;
        let generation = self.current()?;
        let method = match kind {
            InstanceRead::Get => "GetInstance",
            InstanceRead::WaitForStart => "WaitForInstanceStart",
            InstanceRead::WaitForCompletion => "WaitForInstanceCompletion",
        };
        let result = self
            .dispatch_with_cookie(
                &generation,
                method,
                body,
                cookie,
                async |c, req| match kind {
                    InstanceRead::Get => c.rpc.get_instance(req).await,
                    InstanceRead::WaitForStart => c.rpc.wait_for_instance_start(req).await,
                    InstanceRead::WaitForCompletion => {
                        c.rpc.wait_for_instance_completion(req).await
                    }
                },
            )
            .await?;
        self.record(&generation, method, Code::Ok);
        Ok(result.into_inner())
    }

    /// Bound the complete read, including retries. Caller cancellation and deadlines
    /// leave service health unchanged.
    ///
    /// # Errors
    /// Returns cancellation, deadline or read errors.
    pub async fn read_until(
        &self,
        kind: InstanceRead,
        body: GetInstanceRequest,
        deadline: Option<Instant>,
        cancel: impl Future<Output = ()>,
    ) -> Result<GetInstanceResponse> {
        let expired = async {
            if let Some(at) = deadline {
                if at > Instant::now() {
                    tokio::time::sleep_until(at).await;
                }
            } else {
                std::future::pending::<()>().await
            }
        };
        tokio::select! {
            biased;
            ()=cancel=>Err(Status::cancelled("read cancelled").into()),
            ()=expired=>Err(Status::deadline_exceeded("read deadline elapsed").into()),
            result=self.read(kind,body)=>result,
        }
    }

    /// Fetch an existing orchestration.
    ///
    /// # Errors
    /// Returns read errors, missing instances and malformed responses.
    pub async fn fetch(&self, id: &str, payloads: bool) -> Result<OrchestrationState> {
        let response = self
            .read(
                InstanceRead::Get,
                GetInstanceRequest {
                    instance_id: id.into(),
                    get_inputs_and_outputs: payloads,
                },
            )
            .await?;
        if !response.exists {
            return Err(ClientError::InstanceNotFound.into());
        }
        let state = response
            .orchestration_state
            .context("missing orchestration state")?;
        if payloads && let Some(resolver) = &self.settings.resolver {
            return (resolver.0)(state).await;
        }
        Ok(state)
    }

    /// Resolve stored payloads before applying the selected data converter.
    ///
    /// # Errors
    /// Returns fetch, store and deserialization errors.
    pub async fn fetch_output(&self, id: &str) -> Result<Option<Value>> {
        let state = self.fetch(id, true).await?;
        let raw = state.output.as_deref();
        if let Some(converter) = self.settings.scheduler.converter.as_ref().or(self
            .settings
            .trailing
            .converter
            .as_ref())
        {
            return converter.deserialize(raw)?.into_typed();
        }
        Ok(raw.map(serde_json::from_str).transpose()?)
    }

    /// Start an orchestration with the prepared version, converter and producer span.
    ///
    /// # Errors
    /// Returns validation, conversion, authentication and scheduler errors.
    pub async fn start(&self, id: &str, name: &str, input: Option<Value>) -> Result<String> {
        self.require_client()?;
        let generation = self.current()?;
        let version = self.settings.scheduler.version.as_deref().or(self
            .settings
            .trailing
            .version
            .as_deref());
        let mut body = crate::start_request(id, name, version, None)?;
        body.input = self.settings.encode(input)?;
        let span = generation.0.tracer.trace_request(&mut body);
        Tracer::rpc(span, async {
            let response = self
                .dispatch(&generation, "StartInstance", body, async |c, req| {
                    c.rpc.start_instance(req).await
                })
                .await?;
            self.record(&generation, "StartInstance", Code::Ok);
            Ok(response.instance_id)
        })
        .await
    }

    /// Send an event once, including when the server loses the acknowledgement.
    ///
    /// # Errors
    /// Returns role, authentication and service errors.
    pub async fn raise_event(&self, id: &str, name: &str, input: Option<Value>) -> Result<()> {
        self.require_client()?;
        let generation = self.current()?;
        let body = RaiseEventRequest {
            instance_id: id.into(),
            name: name.into(),
            input: self.settings.encode(input)?,
        };
        let span = generation.0.tracer.start_event(name, id);
        crate::tracing::Tracer::rpc(span, async {
            self.dispatch(&generation, "RaiseEvent", body, async |c, req| {
                c.rpc.raise_event(req).await
            })
            .await?;
            self.record(&generation, "RaiseEvent", Code::Ok);
            Ok(())
        })
        .await
    }

    /// Purge one orchestration. Recursion defaults to true.
    ///
    /// # Errors
    /// Returns validation, authentication and service errors.
    pub async fn purge_orchestration(
        &self,
        id: &str,
        recursive: Option<bool>,
    ) -> Result<PurgeResult> {
        self.require_client()?;
        let generation = self.current()?;
        let body = Purge::instance(id, recursive).into_request()?;
        let response = self
            .dispatch(&generation, "PurgeInstances", body, async |c, req| {
                c.rpc.purge_instances(req).await
            })
            .await?;
        self.record(&generation, "PurgeInstances", Code::Ok);
        Ok(response.into())
    }

    /// Open a retained-history stream. Only the final stream outcome updates recovery.
    ///
    /// # Errors
    /// Returns role, authentication and stream-open errors.
    pub async fn history(&self, body: StreamInstanceHistoryRequest) -> Result<HistoryStream> {
        self.require_client()?;
        let generation = self.current()?;
        let stream = self
            .dispatch_stream(
                &generation,
                "StreamInstanceHistory",
                body,
                async |c, req| c.rpc.stream_instance_history(req).await,
            )
            .await?;
        Ok(HistoryStream {
            owner: self.clone(),
            lease: Some((generation, stream)),
        })
    }

    /// Subscribe with the same worker identity used for Hello.
    ///
    /// # Errors
    /// Returns role, authentication or stream-open errors.
    pub async fn work_items(&self, body: GetWorkItemsRequest) -> Result<ManagedStream<WorkItem>> {
        ensure!(
            self.role == RpcRole::Worker,
            "work items require a worker channel"
        );
        self.dispatch_stream(&self.current()?, "GetWorkItems", body, async |c, req| {
            c.rpc.get_work_items(req).await
        })
        .await
    }
}
pub struct HistoryStream {
    owner: ManagedTransport,
    lease: Option<(Arc<ChannelGeneration>, ManagedStream<HistoryChunk>)>,
}
impl HistoryStream {
    /// Receive the next chunk. The stream is exhausted after an error or EOF.
    ///
    /// # Errors
    /// Returns transport, message-size or service failures.
    pub async fn message(&mut self) -> Result<Option<HistoryChunk>> {
        let Some((generation, stream)) = &mut self.lease else {
            return Ok(None);
        };
        let result = stream.message().await;
        if !matches!(result, Ok(Some(_))) {
            let code = result.as_ref().err().map_or(Code::Ok, Status::code);
            self.owner.record(generation, "StreamInstanceHistory", code);
            self.lease = None;
        }
        result.map_err(status_error)
    }
}

/// Blocking management entry point for synchronous callers. Create, use and
/// drop it outside an async runtime.
pub struct BlockingTransport {
    client: ManagedTransport,
    runtime: Runtime,
}
impl BlockingTransport {
    /// # Errors
    /// Returns runtime setup, connection and Hello errors.
    pub fn connect(
        options: ConnectionOptions<AsyncCredential>,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
    ) -> Result<Self> {
        Self::connect_with(options, region, factory, clock, TransportOptions::default())
    }
    pub fn client_policy(&self) -> Arc<ClientPolicy> {
        self.client.client_policy()
    }
    /// # Errors
    /// Returns validation, runtime setup, connection and handshake errors.
    pub fn connect_with(
        options: ConnectionOptions<AsyncCredential>,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
        settings: TransportOptions,
    ) -> Result<Self> {
        ensure!(
            tokio::runtime::Handle::try_current().is_err(),
            "use ManagedTransport inside a Tokio runtime"
        );
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let client = runtime.block_on(ManagedTransport::connect_with(
            options,
            RpcRole::Client,
            region,
            factory,
            clock,
            settings,
        ))?;
        Ok(Self { client, runtime })
    }
    /// # Errors
    /// Returns validation, authentication and service errors.
    pub fn purge_orchestration(&self, id: &str, recursive: Option<bool>) -> Result<PurgeResult> {
        self.runtime
            .block_on(self.client.purge_orchestration(id, recursive))
    }
    /// # Errors
    /// Returns read, missing-instance and malformed response errors.
    pub fn fetch(&self, id: &str, payloads: bool) -> Result<OrchestrationState> {
        self.runtime.block_on(self.client.fetch(id, payloads))
    }
}

/// A prepared worker owns exactly one intake stream and settles deliveries on
/// its worker-scoped transport. Construction performs no authentication or I/O.
pub struct ManagedWorker {
    cookies: Option<SchedulerCookies>,
    connector: Option<Arc<PreparedConnector<AsyncCredential>>>,
    options: ConnectionOptions<AsyncCredential>,
    settings: Arc<TransportOptions>,
    policy: Arc<WorkerPolicy>,
    active: Option<(ManagedTransport, ManagedStream<WorkItem>)>,
}
impl ManagedWorker {
    /// # Errors
    /// Returns invalid connection or interceptor settings.
    pub fn new(
        mut options: ConnectionOptions<AsyncCredential>,
        settings: TransportOptions,
    ) -> Result<Self> {
        if options.worker_id.is_empty() {
            options.worker_id = default_worker_id();
        }
        options.validate()?;
        settings.validate()?;
        let policy = settings.worker_policy.clone().unwrap_or_default();
        Ok(Self {
            options,
            connector: None,
            cookies: None,
            settings: Arc::new(settings),
            policy,
            active: None,
        })
    }
    pub fn running(&self) -> bool {
        self.active.is_some()
    }
    pub fn policy(&self) -> &Arc<WorkerPolicy> {
        &self.policy
    }
    pub fn properties_provider(&self) -> Option<&PropertiesProvider> {
        self.settings.properties.as_ref()
    }
    /// Start intake only after a successful worker handshake. After the first
    /// successful subscription, restarts reuse its provider and region. Construct
    /// a new worker to change either setting.
    ///
    /// # Errors
    /// Returns duplicate start, connection, handshake and subscription errors.
    pub async fn start(
        &mut self,
        region: Option<&str>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
        subscription: GetWorkItemsRequest,
    ) -> Result<()> {
        ensure!(!self.running(), "worker already running");
        let transport = ManagedTransport::open_with_affinity(
            RpcRole::Worker,
            || match &self.connector {
                Some(connector) => Ok(connector.clone()),
                None => PreparedConnector::prepare(&self.options, RpcRole::Worker, region, factory)
                    .map(Arc::new),
            },
            clock,
            self.settings.clone(),
            self.cookies.clone(),
        )
        .await?;
        let opening = transport.work_items(subscription);
        let stream = match self.policy.idle_timeout() {
            Some(limit) => timeout(limit, opening)
                .await
                .map_err(|_| crate::resilience::StreamEnd::SilentDisconnect)??,
            None => opening.await?,
        };
        self.connector = Some(transport.current()?.1.clone());
        self.cookies = transport.cookies.clone();
        self.active = Some((transport, stream));
        Ok(())
    }
    pub async fn stop(&mut self) {
        if let Some((transport, stream)) = self.active.take() {
            drop(stream);
            transport.close().await;
        }
    }
    /// Take the next work item for custom dispatch. EOF and failed reads stop intake.
    ///
    /// # Errors
    /// Returns stopped worker, stream transport or idle timeout errors.
    pub async fn next_item(&mut self) -> Result<Option<WorkItem>> {
        let (_, stream) = self.active.as_mut().context("worker is stopped")?;
        let item = crate::worker::receive(*self.policy, stream.message()).await;
        if !matches!(item, Ok(Some(_))) {
            self.stop().await;
        }
        item
    }

    /// Replay one inline orchestration on an orchestration-only subscription.
    /// An uncertain settlement discards the intake stream before another delivery.
    ///
    /// # Errors
    /// Returns intake, delivery type or nonordinary replay and settlement errors.
    pub async fn dispatch_next(
        &mut self,
        workflow: &impl crate::Workflow,
        close: impl FnOnce() -> Result<()>,
        log: impl FnMut(&str, &anyhow::Error),
    ) -> Result<()> {
        let item = self.next_item().await?.context("worker stream ended")?;
        let mut sink =
            WorkerSettlement(self.active.as_ref().context("worker is stopped")?.0.clone());
        let provider = self.settings.properties.clone();
        let mut reset = false;
        let outcome = dispatch_recovery::dispatch(
            &mut sink,
            item,
            |request, log| {
                dispatch_recovery::replay_with_properties(
                    workflow,
                    request,
                    Ok,
                    close,
                    log,
                    &|exception| {
                        provider
                            .as_ref()
                            .map_or(Ok(Value::Null), |get| get(exception))
                    },
                )
                .map(Some)
            },
            || {
                reset = true;
                Ok(())
            },
            log,
        )
        .await;
        if reset || outcome.is_err() {
            self.stop().await;
        }
        outcome
    }
}
struct WorkerSettlement(ManagedTransport);
impl Settlement for WorkerSettlement {
    async fn complete(&mut self, body: OrchestratorResponse) -> Result<()> {
        self.0
            .dispatch(
                &self.0.current()?,
                "CompleteOrchestratorTask",
                body,
                async |c, req| c.rpc.complete_orchestrator_task(req).await,
            )
            .await?;
        Ok(())
    }
    async fn abandon(&mut self, body: AbandonOrchestrationTaskRequest) -> Result<()> {
        self.0
            .dispatch(
                &self.0.current()?,
                "AbandonTaskOrchestratorWorkItem",
                body,
                async |c, req| c.rpc.abandon_task_orchestrator_work_item(req).await,
            )
            .await?;
        Ok(())
    }
}
