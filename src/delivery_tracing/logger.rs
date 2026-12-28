//! Python-compatible component construction and client trace policy.
//! Pass a connection factory so logging can be validated before opening a channel.
use crate::{
    Client, ReplayLogLevel as Level,
    client_lifecycle::{ChannelOptions, Worker},
    connection_options::{ConnectionOptions, CredentialSpec},
    managed_options::RpcRole,
    managed_transport::{BlockingTransport, ManagedTransport, ManagedWorker, TransportOptions},
    resource_id::{AsyncCredential, Clock},
    tracing::{Span, SpanSink, Tracer},
    wire::{CreateInstanceRequest, GetWorkItemsRequest},
};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::{
    panic::{AssertUnwindSafe, Location, catch_unwind},
    sync::Arc,
};
use tokio::runtime::{Builder, Handle, Runtime};

pub type Handler = Arc<dyn Fn(&str) + Send + Sync>;
pub type Formatter = Arc<dyn Fn(&str, Level, &str) -> String + Send + Sync>;

/// A component shares its application's logger by identity. A parent enables propagation.
pub struct Logger {
    pub name: String,
    pub level: Level,
    pub handler: Handler,
    pub formatter: Formatter,
    pub parent: Option<Arc<Logger>>,
}
impl Logger {
    #[must_use]
    pub fn new(name: impl Into<String>, level: Level, handler: Handler) -> Self {
        Self {
            name: name.into(),
            level,
            handler,
            parent: None,
            formatter: Arc::new(|name, level, message| {
                let now = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now());
                format!(
                    "{} {name} {}: {message}",
                    now.format("%Y-%m-%d %H:%M:%S%.3f"),
                    format!("{level:?}").to_ascii_uppercase()
                )
            }),
        }
    }
    #[must_use]
    pub fn format(&self, level: Level, message: &str) -> String {
        (self.formatter)(&self.name, level, message)
    }
    /// A failed application callback must not change an RPC outcome.
    pub fn log(&self, level: Level, message: &str) {
        if level < self.level {
            return;
        }
        let _ = catch_unwind(AssertUnwindSafe(|| {
            (self.handler)(&self.format(level, message))
        }));
        if let Some(parent) = &self.parent {
            parent.log(level, message);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Deprecation {
    pub message: &'static str,
    pub caller: &'static Location<'static>,
}

/// Python client defaults are local to this adapter. A sink is optional.
#[derive(Clone)]
pub struct Diagnostics {
    pub logger: Option<Arc<Logger>>,
    pub log_handler: Option<Handler>,
    pub log_formatter: Option<Formatter>,
    pub warning: Arc<dyn Fn(Deprecation) + Send + Sync>,
    pub emit_trace_spans: bool,
    pub sink: Option<Arc<dyn SpanSink>>,
}
impl Default for Diagnostics {
    fn default() -> Self {
        Self {
            logger: None,
            log_handler: None,
            log_formatter: None,
            warning: Arc::new(|w| eprintln!("{}: DeprecationWarning: {}", w.caller, w.message)),
            emit_trace_spans: true,
            sink: None,
        }
    }
}

/// A live SDK transport paired with its resolved logger.
pub struct Logged<T> {
    inner: T,
    logger: Arc<Logger>,
}
impl<T> Logged<T> {
    fn ready(logger: Arc<Logger>, result: Result<T>) -> Result<Self> {
        match result {
            Ok(inner) => {
                logger.log(Level::Debug, "component ready");
                Ok(Self { inner, logger })
            }
            Err(e) => {
                logger.log(Level::Error, "component initialization failed");
                Err(e)
            }
        }
    }
    #[must_use]
    pub fn logger(&self) -> &Arc<Logger> {
        &self.logger
    }
    pub fn inner(&self) -> &T {
        &self.inner
    }
    pub fn inner_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}
impl Logged<Client> {
    /// # Errors
    /// Returns the original validation or scheduler error.
    pub async fn schedule(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.inner
            .schedule(request)
            .await
            .inspect_err(|_| self.logger.log(Level::Error, "schedule failed"))
    }
    /// # Errors
    /// Returns the original scheduler error.
    pub async fn raise_event(&mut self, id: &str, name: &str, input: Option<Value>) -> Result<()> {
        self.inner
            .raise_event(id, name, input)
            .await
            .inspect_err(|_| self.logger.log(Level::Error, "raise event failed"))
    }
}

/// Synchronous access on a dedicated current-thread runtime. Keep the client
/// on a blocking thread for its entire lifetime, including drop.
pub struct Blocking {
    client: Logged<Client>,
    runtime: Runtime,
}
impl Blocking {
    #[must_use]
    pub fn logger(&self) -> &Arc<Logger> {
        self.client.logger()
    }
    /// # Errors
    /// Returns the original validation or scheduler error.
    pub fn schedule(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.runtime.block_on(self.client.schedule(request))
    }
    /// # Errors
    /// Returns the original scheduler error.
    pub fn raise_event(&mut self, id: &str, name: &str, input: Option<Value>) -> Result<()> {
        self.runtime
            .block_on(self.client.raise_event(id, name, input))
    }
}
impl Diagnostics {
    #[must_use]
    pub fn with_sink(mut self, sink: impl SpanSink + 'static) -> Self {
        self.sink = Some(Arc::new(sink));
        self
    }
    fn tracer(&self) -> Tracer {
        if !self.emit_trace_spans {
            return Tracer::propagate_only();
        }
        let sink = self.sink.clone();
        Tracer::new(move |span: &Span| {
            if let Some(sink) = &sink {
                sink.export(span)
            }
        })
    }
    #[track_caller]
    fn resolve(&self, name: &str) -> Result<Arc<Logger>> {
        let legacy = self.log_handler.is_some() || self.log_formatter.is_some();
        if let Some(logger) = &self.logger {
            ensure!(
                !legacy,
                "'logger' cannot be combined with 'log_handler' or 'log_formatter'."
            );
            return Ok(logger.clone());
        }
        if legacy {
            (self.warning)(Deprecation {
                caller: Location::caller(),
                message: "'log_handler' and 'log_formatter' are deprecated. Configure and pass a 'logger' instead.",
            });
        }
        let (level, handler) = match &self.log_handler {
            Some(sink) => (Level::Debug, sink.clone()),
            None => (
                Level::Info,
                Arc::new(|line: &str| eprintln!("{line}")) as Handler,
            ),
        };
        let mut logger = Logger::new(name, level, handler);
        if let Some(formatter) = &self.log_formatter {
            logger.formatter = formatter.clone();
        }
        Ok(Arc::new(logger))
    }
    /// Capture the application call site before entering async code.
    ///
    /// # Errors
    /// Reports invalid logging options and connection errors.
    #[track_caller]
    pub fn client<F: Future<Output = Result<Client>>>(
        &self,
        connect: impl FnOnce() -> F,
    ) -> impl Future<Output = Result<Logged<Client>>> {
        let logger = self.resolve("durabletask-client");
        async move {
            let logger = logger?;
            let mut client = Logged::ready(logger, connect().await)?;
            client.inner.set_tracer(self.tracer());
            Ok(client)
        }
    }
    /// # Errors
    /// Rejects nested runtimes, invalid logging and connection failures.
    #[track_caller]
    pub fn blocking<F: Future<Output = Result<Client>>>(
        &self,
        connect: impl FnOnce() -> F,
    ) -> Result<Blocking> {
        let logger = self.resolve("durabletask-client")?;
        ensure!(
            Handle::try_current().is_err(),
            "use the async client inside Tokio"
        );
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let mut client = Logged::ready(logger, runtime.block_on(async { connect().await }))?;
        client.inner.set_tracer(self.tracer());
        Ok(Blocking { client, runtime })
    }
    /// # Errors
    /// Reports invalid logging options and supervisor setup failures.
    #[track_caller]
    pub fn worker(
        &self,
        options: ChannelOptions,
        subscription: GetWorkItemsRequest,
    ) -> Result<Logged<Worker>> {
        let logger = self.resolve("durabletask-worker")?;
        Logged::ready(logger, Worker::owned(options, subscription))
    }
    fn settings(&self) -> TransportOptions {
        TransportOptions {
            tracer: Some(self.tracer()),
            ..Default::default()
        }
    }
    /// # Errors
    /// Reports invalid logging, credential, connection or handshake failures.
    #[track_caller]
    pub fn managed_client(
        &self,
        options: ConnectionOptions<AsyncCredential>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
    ) -> impl Future<Output = Result<Logged<ManagedTransport>>> {
        let logger = self.resolve("durabletask-client");
        async move {
            let logger = logger?;
            Logged::ready(
                logger,
                ManagedTransport::connect_with(
                    options,
                    RpcRole::Client,
                    None,
                    factory,
                    clock,
                    self.settings(),
                )
                .await,
            )
        }
    }
    /// # Errors
    /// Reports invalid logging, runtime, credential, connection or handshake failures.
    #[track_caller]
    pub fn managed_blocking(
        &self,
        options: ConnectionOptions<AsyncCredential>,
        factory: impl FnOnce(CredentialSpec) -> Result<AsyncCredential>,
        clock: Clock,
    ) -> Result<Logged<BlockingTransport>> {
        let logger = self.resolve("durabletask-client")?;
        Logged::ready(
            logger,
            BlockingTransport::connect_with(options, None, factory, clock, self.settings()),
        )
    }
    /// # Errors
    /// Reports invalid logging and worker configuration.
    #[track_caller]
    pub fn managed_worker(
        &self,
        options: ConnectionOptions<AsyncCredential>,
        settings: TransportOptions,
    ) -> Result<Logged<ManagedWorker>> {
        let logger = self.resolve("durabletask-worker")?;
        Logged::ready(logger, ManagedWorker::new(options, settings))
    }
}
