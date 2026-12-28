//! Python-compatible worker subscriptions, bounded local dispatch and activity execution.
//! A run owns one registry snapshot. Keep its batch future alive through drain.
//! Return prepared responses from handlers and send them on the originating connection.
//! An ambiguous completion must never be treated as a preparation error.

use crate::{
    EntityId, VersionMatch, Workflow,
    activity_context::ActivityIdentity,
    dispatch_recovery::{self, Exception},
    python_codec::{DEFAULT_DATA_CONVERTER, DataConverter},
    wire::{history_event::EventType as Event, work_item::Request, *},
    worker_completion::Lease,
    worker_options::{Filters, Registry, Routing, Selection, WorkerOptions},
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::Value;
use std::{
    any::Any,
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fmt,
    sync::{Arc, Mutex},
};
use tokio::{runtime::Builder, task::JoinSet};

/// Per-kind work limits and a shared ceiling for synchronous handlers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConcurrencyOptions {
    pub activities: usize,
    pub orchestrations: usize,
    pub entities: usize,
    pub threads: usize,
}
impl Default for ConcurrencyOptions {
    fn default() -> Self {
        let n = std::thread::available_parallelism().map_or(1, usize::from);
        let limit = n.saturating_mul(100);
        Self {
            activities: limit,
            orchestrations: limit,
            entities: limit,
            threads: n.saturating_add(4),
        }
    }
}
/// Automatic projection occurs at startup, after registration.
#[derive(Clone, Default)]
pub enum FilterMode {
    #[default]
    Off,
    Automatic,
    Explicit(Arc<WorkItemFilters>),
}
#[derive(Default)]
struct State {
    running: bool,
    filters: FilterMode,
}
type PropertiesProvider = dyn Fn(&Exception) -> Result<Value> + Send + Sync;

#[derive(Default)]
pub struct Worker {
    properties: Option<Box<PropertiesProvider>>,
    options: Arc<ConcurrencyOptions>,
    state: Mutex<State>,
}
impl Worker {
    /// # Errors
    /// Rejects zero widths and values outside the wire range.
    pub fn new(options: Arc<ConcurrencyOptions>) -> Result<Self> {
        for n in [
            options.activities,
            options.orchestrations,
            options.entities,
            options.threads,
        ] {
            ensure!(
                n > 0 && i32::try_from(n).is_ok(),
                "invalid worker concurrency"
            );
        }
        Ok(Self {
            options,
            state: Mutex::default(),
            properties: None,
        })
    }
    /// Supply structured diagnostics for ordinary Python activity exceptions
    /// dispatched by this worker's runs.
    #[must_use]
    pub fn with_exception_properties_provider(
        mut self,
        provider: impl Fn(&Exception) -> Result<Value> + Send + Sync + 'static,
    ) -> Self {
        self.properties = Some(Box::new(provider));
        self
    }

    #[must_use]
    pub fn concurrency_options(&self) -> &Arc<ConcurrencyOptions> {
        &self.options
    }
    fn state(&self) -> Result<std::sync::MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| anyhow::anyhow!("worker state poisoned"))
    }
    /// # Errors
    /// Reports a poisoned configuration lock.
    pub fn filters(&self) -> Result<FilterMode> {
        Ok(self.state()?.filters.clone())
    }
    /// # Errors
    /// A running worker cannot change its subscription.
    pub fn set_filters(&self, filters: FilterMode) -> Result<()> {
        let mut state = self.state()?;
        ensure!(
            !state.running,
            "filters cannot be changed while the worker is running"
        );
        state.filters = filters;
        Ok(())
    }
    /// Accept an opaque filter object from a language binding without copying it.
    /// # Errors
    /// Rejects the wrong type before changing the configuration.
    pub fn set_extension_filters(&self, value: Arc<dyn Any + Send + Sync>) -> Result<()> {
        let filters = value
            .downcast::<WorkItemFilters>()
            .map_err(|_| anyhow::anyhow!("expected a WorkItemFilters instance"))?;
        self.set_filters(FilterMode::Explicit(filters))
    }
    /// Freeze the current registry and produce a GetWorkItems request.
    /// # Errors
    /// Rejects a concurrent run or invalid projection. Dropping the run permits restart.
    pub fn start<'a>(
        &'a self,
        registry: Registry<'a>,
        version: Option<(VersionMatch, Option<&str>)>,
    ) -> Result<Run<'a>> {
        let mut state = self.state()?;
        ensure!(!state.running, "worker already running");
        let names = |entries: &[(&'a str, &'a str)]| {
            let mut seen = HashSet::new();
            entries
                .iter()
                .map(|e| e.0)
                .filter(|name| seen.insert(*name))
                .collect::<Vec<_>>()
        };
        let named = match &state.filters {
            FilterMode::Off => None,
            FilterMode::Explicit(f) => Some((**f).clone()),
            FilterMode::Automatic => Some(WorkItemFilters::from_registry(
                &names(registry.orchestrations),
                &names(registry.activities),
                registry.entities,
                version,
            )?),
        };
        let selection = match named.clone() {
            None => Selection::Unrestricted,
            Some(named) => Selection::Explicit(Filters {
                named,
                ..Default::default()
            }),
        };
        let options = &self.options;
        let sub = WorkerOptions {
            orchestrations: options.orchestrations.try_into()?,
            activities: options.activities.try_into()?,
            entities: options.entities.try_into()?,
            selection,
            ..Default::default()
        }
        .prepare(registry)?;
        let mut request = sub.request();
        // Python transmits partial filter lists. The Go projection can omit them.
        request.work_item_filters = named;
        state.running = true;
        Ok(Run {
            owner: self,
            registry,
            routing: sub.routing,
            version: version.map(|(strategy, label)| (strategy, label.map(str::to_owned))),
            request,
        })
    }
}
pub struct Run<'a> {
    owner: &'a Worker,
    registry: Registry<'a>,
    routing: Routing,
    version: Option<(VersionMatch, Option<String>)>,
    request: GetWorkItemsRequest,
}
impl Drop for Run<'_> {
    fn drop(&mut self) {
        self.owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .running = false;
    }
}
/// Completed values retain intake order. Check unconfirmed releases before reuse.
#[derive(Debug)]
#[must_use]
pub struct Batch<T> {
    pub completed: Vec<T>,
    pub failed: Vec<anyhow::Error>,
    /// Leases with an uncertain outcome must be handled by the owning stream.
    pub unconfirmed: Vec<(Lease, anyhow::Error)>,
    /// Maximum allocated tasks for orchestrations, activities and entities.
    pub peak: [usize; 3],
}
fn registered(entries: &[(&str, &str)], name: &str, version: &str) -> bool {
    entries
        .iter()
        .any(|&(n, v)| n == name && (v.is_empty() || v == version))
}
impl Run<'_> {
    /// Dispatch a registered activity using this worker's exception provider.
    ///
    /// # Errors
    /// Rejects unsubscribed activities and propagates control or delivery errors.
    pub async fn dispatch_activity<T>(
        &self,
        activities: &Activities,
        req: &ActivityRequest,
        token: String,
        hook: impl Fn(Hook, &ActivityRequest),
        deliver: impl AsyncFnOnce(ActivityResponse) -> Result<T>,
    ) -> Result<T> {
        let version = req.version.as_deref().unwrap_or_default();
        ensure!(
            registered(self.registry.activities, &req.name, version)
                && self.routing.activity(&req.name, version),
            "unsubscribed activity"
        );
        activities
            .dispatch_with(req, token, hook, deliver, self.owner.properties.as_deref())
            .await
    }

    #[must_use]
    pub fn request(&self) -> &GetWorkItemsRequest {
        &self.request
    }
    fn entity_allowed(&self, instance: &str) -> bool {
        EntityId::parse_python(instance).is_ok_and(|id| {
            self.routing.entity(id.name())
                && self
                    .registry
                    .entities
                    .iter()
                    .any(|n| n.to_lowercase() == id.name())
        })
    }
    fn admit(&self, request: &Request, token: String) -> Result<(usize, Lease, bool)> {
        Ok(match request {
            Request::OrchestratorRequest(req) => {
                let valid = !req.instance_id.is_empty()
                    && !req.requires_history_streaming
                    && req
                        .past_events
                        .iter()
                        .chain(&req.new_events)
                        .find_map(|event| {
                            let Event::ExecutionStarted(e) = event.event_type.as_ref()? else {
                                return None;
                            };
                            let v = e.version.as_deref().unwrap_or_default();
                            Some(
                                registered(self.registry.orchestrations, &e.name, v)
                                    && self.routing.orchestration(&e.name, v),
                            )
                        })
                        .unwrap_or(false);
                (0, Lease::Orchestration(token), valid)
            }
            Request::ActivityRequest(req) => {
                let v = req.version.as_deref().unwrap_or_default();
                (
                    1,
                    Lease::Activity(token),
                    req.orchestration_instance
                        .as_ref()
                        .is_some_and(|instance| !instance.instance_id.is_empty())
                        && registered(self.registry.activities, &req.name, v)
                        && self.routing.activity(&req.name, v),
                )
            }
            Request::EntityRequest(req) => (
                2,
                Lease::Entity(token),
                self.entity_allowed(&req.instance_id),
            ),
            Request::EntityRequestV2(req) => (
                2,
                Lease::Entity(token),
                self.entity_allowed(&req.instance_id),
            ),
            Request::HealthPing(_) => bail!("handle health pings before batch submission"),
        })
    }
    /// Prepare a finite group of hydrated deliveries. Each kind has its own FIFO.
    /// Allocate only after capacity is available. A handler error or panic releases
    /// exactly its own lease. Do not submit settlement RPCs from the prepare callback.
    ///
    /// # Errors
    /// Rejects missing or duplicate tokens and malformed envelopes before dispatch.
    /// A release error is retained in the batch alongside successful preparations.
    pub async fn batch<T, F, Fut>(
        &mut self,
        items: Vec<WorkItem>,
        prepare: F,
        mut release: impl AsyncFnMut(Lease) -> Result<()>,
    ) -> Result<Batch<T>>
    where
        T: Send + 'static,
        F: Fn(WorkItem) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let mut queues = [VecDeque::new(), VecDeque::new(), VecDeque::new()];
        let mut tokens = HashSet::new();
        let mut failures = Vec::new();
        for (pos, item) in items.into_iter().enumerate() {
            let token = item.completion_token.clone();
            ensure!(
                !token.is_empty() && tokens.insert(token.clone()),
                "missing or duplicate worker token"
            );
            let (lane, lease, allowed) = self.admit(
                item.request.as_ref().context("missing work item request")?,
                token,
            )?;
            if allowed {
                queues[lane].push_back((pos, lease, item))
            } else {
                failures.push((
                    pos,
                    lease,
                    anyhow::anyhow!("delivery rejected by registration or filters"),
                ))
            }
        }
        let options = &self.owner.options;
        let limits = [options.orchestrations, options.activities, options.entities];
        let mut jobs = JoinSet::new();
        let mut leases = HashMap::new();
        let mut active = [0usize; 3];
        let mut peak = active;
        let prepare = Arc::new(prepare);
        let mut completed = Vec::new();
        loop {
            for (lane, queue) in queues.iter_mut().enumerate() {
                while active[lane] < limits[lane] {
                    let Some((pos, lease, item)) = queue.pop_front() else {
                        break;
                    };
                    let run = prepare.clone();
                    let handle = jobs.spawn(async move { run(item).await });
                    leases.insert(handle.id(), (lane, pos, lease));
                    active[lane] += 1;
                    peak[lane] = peak[lane].max(active[lane]);
                }
            }
            let Some(joined) = jobs.join_next_with_id().await else {
                break;
            };
            let (id, result) = match joined {
                Ok(pair) => pair,
                Err(e) => (e.id(), Err(e.into())),
            };
            let (lane, pos, lease) = leases.remove(&id).context("untracked worker task")?;
            active[lane] -= 1;
            match result {
                Ok(value) => completed.push((pos, value)),
                Err(e) => failures.push((pos, lease, e)),
            }
        }
        completed.sort_unstable_by_key(|v| v.0);
        failures.sort_unstable_by_key(|v| v.0);
        let mut failed = Vec::new();
        let mut unconfirmed = Vec::new();
        for (_, lease, error) in failures {
            if let Err(e) = release(lease.clone()).await {
                unconfirmed.push((lease, e));
            }
            failed.push(error);
        }
        Ok(Batch {
            completed: completed.into_iter().map(|(_, v)| v).collect(),
            failed,
            unconfirmed,
            peak,
        })
    }
    /// Drain synchronous handlers on a shared bounded blocking pool outside Tokio.
    /// # Errors
    /// Propagates runtime construction and batch errors.
    pub fn blocking_batch<T, F>(
        &mut self,
        items: Vec<WorkItem>,
        prepare: F,
        mut release: impl FnMut(Lease) -> Result<()>,
    ) -> Result<Batch<T>>
    where
        T: Send + 'static,
        F: Fn(WorkItem) -> Result<T> + Send + Sync + 'static,
    {
        ensure!(
            tokio::runtime::Handle::try_current().is_err(),
            "use batch inside Tokio"
        );
        let runtime = Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(self.owner.options.threads)
            .build()?;
        let prepare = Arc::new(prepare);
        runtime.block_on(self.batch(
            items,
            move |item| {
                let run = prepare.clone();
                async move { tokio::task::spawn_blocking(move || run(item)).await? }
            },
            async |lease| release(lease),
        ))
    }
}

/// Missing registrations are distinct from application errors and malformed input.
#[derive(Debug)]
pub struct ActivityNotRegistered(pub String);
impl fmt::Display for ActivityNotRegistered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Activity function named '{}' was not registered!",
            self.0
        )
    }
}
impl std::error::Error for ActivityNotRegistered {}
type Handler = dyn Fn(ActivityIdentity<'_>, Option<Value>) -> Result<Option<Value>> + Send + Sync;
#[derive(Default)]
pub struct Activities(BTreeMap<String, Box<Handler>>);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hook {
    Started,
    Completed,
}
impl Activities {
    /// # Errors
    /// Rejects empty or duplicate names.
    pub fn register(
        &mut self,
        name: &str,
        handler: impl Fn(ActivityIdentity<'_>, Option<Value>) -> Result<Option<Value>>
        + Send
        + Sync
        + 'static,
    ) -> Result<()> {
        ensure!(
            !name.is_empty() && !self.0.contains_key(name),
            "invalid or duplicate activity"
        );
        self.0.insert(name.into(), Box::new(handler));
        Ok(())
    }
    /// # Errors
    /// Fails before decoding input if no handler is registered.
    pub fn execute(&self, request: &ActivityRequest) -> Result<Option<String>> {
        let handler = self
            .0
            .get(&request.name)
            .ok_or_else(|| ActivityNotRegistered(request.name.clone()))?;
        let instance = &request
            .orchestration_instance
            .as_ref()
            .context("missing activity instance")?
            .instance_id;
        ensure!(!instance.is_empty(), "empty activity instance");
        let id = ActivityIdentity {
            instance_id: instance,
            name: &request.name,
            version: request.version.as_deref().unwrap_or_default(),
            task_id: request.task_id,
        };
        let input: Option<Value> = DEFAULT_DATA_CONVERTER
            .deserialize(request.input.as_deref())?
            .into_typed()?;
        let value = handler(id, input)?;
        DEFAULT_DATA_CONVERTER.serialize(value.as_ref())
    }
    /// Deliver one hydrated activity. The closing hook also runs on unwind and cancellation.
    /// # Errors
    /// Preserves control signals and unconfirmed delivery errors.
    pub async fn dispatch<T>(
        &self,
        req: &ActivityRequest,
        token: String,
        hook: impl Fn(Hook, &ActivityRequest),
        deliver: impl AsyncFnOnce(ActivityResponse) -> Result<T>,
    ) -> Result<T> {
        self.dispatch_with(req, token, hook, deliver, None).await
    }

    async fn dispatch_with<T>(
        &self,
        req: &ActivityRequest,
        token: String,
        hook: impl Fn(Hook, &ActivityRequest),
        deliver: impl AsyncFnOnce(ActivityResponse) -> Result<T>,
        provider: Option<&PropertiesProvider>,
    ) -> Result<T> {
        ensure!(!token.is_empty(), "missing completion token");
        let id = &req
            .orchestration_instance
            .as_ref()
            .context("missing activity instance")?
            .instance_id;
        ensure!(!id.is_empty(), "empty activity instance");
        hook(Hook::Started, req);
        struct Finish<F: FnOnce()>(Option<F>);
        impl<F: FnOnce()> Drop for Finish<F> {
            fn drop(&mut self) {
                if let Some(f) = self.0.take() {
                    f()
                }
            }
        }
        let _finish = Finish(Some(|| hook(Hook::Completed, req)));
        let mut response = ActivityResponse {
            instance_id: id.clone(),
            task_id: req.task_id,
            completion_token: token,
            ..Default::default()
        };
        match self.execute(req) {
            Ok(value) => response.result = value,
            Err(e) => {
                let details = if let Some(exception) = e.downcast_ref::<Exception>() {
                    if exception.is_control() {
                        return Err(e);
                    }
                    exception.details_with(|error| provider.map_or(Ok(Value::Null), |f| f(error)))
                } else {
                    crate::failure_properties::from_error(&e, |_| Default::default())
                };
                response.failure_details = Some(details);
            }
        }
        deliver(response).await
    }
}

/// Legacy binding entry points. The binding supplies its own warning sink.
pub mod shared {
    use crate::python_codec;
    use anyhow::Result;
    use serde::{Serialize, de::DeserializeOwned};
    pub const AUTO_SERIALIZED: &str = "__durabletask_autoobject__";
    /// # Errors
    /// Propagates the SDK converter error.
    pub fn to_json<T: Serialize + ?Sized>(
        value: &T,
        warn: &mut impl FnMut(&str),
    ) -> Result<String> {
        warn("DeprecationWarning: to_json is deprecated. Use DataConverter.");
        python_codec::to_json(value)
    }
    /// # Errors
    /// Propagates malformed JSON or incompatible expected types.
    pub fn from_json<T: DeserializeOwned>(
        text: &str,
        warn: &mut impl FnMut(&str),
    ) -> Result<Option<T>> {
        warn("DeprecationWarning: from_json is deprecated. Use DataConverter.");
        python_codec::from_json(text)
    }
}

/// Result of closing a suspended generator.
#[derive(Clone, Copy, Debug)]
pub enum Close {
    Done,
    Yielded,
}
/// Run one synchronous Python-compatible replay with an isolated async resource scope.
/// Use a synchronous caller or a blocking worker thread. Snapshot the response before
/// cleanup so a failed encoder cannot retain the suspended execution.
///
/// # Errors
/// Propagates runtime, initialization, replay, snapshot and process-control errors.
/// Ordinary cleanup failures are reported with workflow and instance identity.
pub fn replay_episode<R>(
    workflow: &impl Workflow,
    request: OrchestratorRequest,
    open: impl Future<Output = Result<R>>,
    snapshot: impl FnOnce(OrchestratorResponse) -> Result<OrchestratorResponse>,
    close: impl AsyncFnOnce(R) -> Result<Close>,
    mut log: impl FnMut(&str, &anyhow::Error),
) -> Result<OrchestratorResponse> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let resource = runtime.block_on(open)?;
    let identity = request.instance_id.clone();
    let name = request
        .past_events
        .iter()
        .chain(&request.new_events)
        .find_map(|event| match &event.event_type {
            Some(Event::ExecutionStarted(e)) => Some(e.name.as_str()),
            _ => None,
        })
        .unwrap_or("<unknown>")
        .to_owned();
    dispatch_recovery::replay_with_snapshot(
        workflow,
        request,
        snapshot,
        || match runtime.block_on(close(resource))? {
            Close::Done => Ok(()),
            Close::Yielded => bail!("generator ignored GeneratorExit"),
        },
        &mut |stage, error| {
            if stage == "generator teardown failed" {
                log(
                    &format!("{identity}: Failed to close orchestrator {name} generator."),
                    error,
                )
            } else {
                log(stage, error)
            }
        },
    )
}

impl crate::Context<'_> {
    /// Convert an application result at the Python completion boundary.
    /// Return host exits and control signals as [Exception]. Return ordinary
    /// conversion errors through anyhow. The description is evaluated only on
    /// conversion failure and becomes part of the persisted failure message.
    ///
    /// # Errors
    /// Propagates host exits, invalid completion state, and encoding failures.
    pub fn complete_python_with(
        &mut self,
        encode: impl FnOnce() -> Result<Value> + std::panic::UnwindSafe,
        describe: impl FnOnce() -> String + std::panic::UnwindSafe,
    ) -> Result<Value> {
        self.complete_with(move |_| {
            let error = match encode() {
                Ok(value) => return Ok(value),
                Err(error) if error.is::<Exception>() => return Err(error),
                Err(_) => crate::entity_dispatch::OperationFailure(TaskFailureDetails {
                    error_type: "durabletask.internal.json_encode_output_exception.JsonEncodeOutputException".into(),
                    error_message: format!(
                        "The orchestration result could not be encoded. Object details: {}",
                        describe()
                    ),
                    ..Default::default()
                }),
            };
            Err(error.into())
        })
    }
}

// Compare normalized PEP 440 keys without bounding release components to a
// machine integer. If either label is invalid, Python compares the original text.
mod versions {
    use std::cmp::Ordering;

    type Number<'a> = (usize, &'a str);
    fn number(digits: &str) -> Number<'_> {
        let significant = digits.trim_start_matches('0');
        (significant.len(), significant)
    }
    fn digits<'a>(rest: &mut &'a str) -> Option<Number<'a>> {
        let end = rest.bytes().take_while(u8::is_ascii_digit).count();
        if end == 0 {
            return None;
        }
        let (value, tail) = rest.split_at(end);
        *rest = tail;
        Some(number(value))
    }
    fn separator(value: &str) -> &str {
        value.strip_prefix(['-', '_', '.']).unwrap_or(value)
    }
    fn suffix<'a>(rest: &mut &'a str, labels: &[&str]) -> Option<Number<'a>> {
        let text = separator(rest);
        let tail = labels.iter().find_map(|label| text.strip_prefix(*label))?;
        *rest = separator(tail);
        Some(digits(rest).unwrap_or(number("")))
    }
    #[derive(PartialOrd, Ord, PartialEq, Eq)]
    enum Local<'a> {
        Text(&'a str),
        Numeric(Number<'a>),
    }
    #[derive(PartialOrd, Ord, PartialEq, Eq)]
    struct Key<'a> {
        epoch: Number<'a>,
        release: Vec<Number<'a>>,
        // A development release without a post or pre label precedes alpha.
        pre: (u8, Number<'a>),
        post: Option<Number<'a>>,
        dev: (bool, Option<Number<'a>>),
        local: Vec<Local<'a>>,
    }
    fn parse(text: &str) -> Option<Key<'_>> {
        let mut rest = text.trim();
        rest = rest.strip_prefix('v').unwrap_or(rest);
        let first = digits(&mut rest)?;
        let zero = number("");
        let (epoch, release) = if let Some(tail) = rest.strip_prefix('!') {
            rest = tail;
            (first, digits(&mut rest)?)
        } else {
            (zero, first)
        };
        let mut release = vec![release];
        while let Some(mut tail) = rest.strip_prefix('.') {
            let Some(next) = digits(&mut tail) else { break };
            release.push(next);
            rest = tail;
        }
        while release.last() == Some(&zero) {
            release.pop();
        }
        let pre = suffix(&mut rest, &["alpha", "a"])
            .map(|n| (1, n))
            .or_else(|| suffix(&mut rest, &["beta", "b"]).map(|n| (2, n)))
            .or_else(|| suffix(&mut rest, &["preview", "pre", "rc", "c"]).map(|n| (3, n)));
        let post = if let Some(mut tail) = rest.strip_prefix('-')
            && let Some(n) = digits(&mut tail)
        {
            rest = tail;
            Some(n)
        } else {
            suffix(&mut rest, &["post", "rev", "r"])
        };
        let dev = suffix(&mut rest, &["dev"]);
        let pre = pre.unwrap_or(if post.is_none() && dev.is_some() {
            (0, zero)
        } else {
            (4, zero)
        });
        let mut local = Vec::new();
        if !rest.is_empty() {
            for segment in rest.strip_prefix('+')?.split(['.', '-', '_']) {
                if segment.is_empty() || !segment.bytes().all(|b| b.is_ascii_alphanumeric()) {
                    return None;
                }
                local.push(if segment.bytes().all(|b| b.is_ascii_digit()) {
                    Local::Numeric(number(segment))
                } else {
                    Local::Text(segment)
                });
            }
        }
        Some(Key {
            epoch,
            release,
            pre,
            post,
            dev: (dev.is_none(), dev),
            local,
        })
    }
    pub(super) fn compare(source: &str, worker: &str) -> Ordering {
        if source.is_empty() || worker.is_empty() {
            return source.cmp(worker);
        }
        match (
            parse(&source.to_ascii_lowercase()),
            parse(&worker.to_ascii_lowercase()),
        ) {
            (Some(left), Some(right)) => left.cmp(&right),
            _ => source.cmp(worker),
        }
    }
}

impl Run<'_> {
    /// Prepare one hydrated delivery for [dispatch_recovery::dispatch].
    /// The worker version gates admission independently of the exact workflow
    /// registration selected for the recorded version. A rejected delivery
    /// returns None for abandonment. Only an opened generator needs closing.
    ///
    /// # Errors
    /// Rejects incomplete history and unsubscribed workflows. Propagates
    /// replay and control failures to the owner of the original lease.
    pub fn replay_orchestration<W: Workflow>(
        &self,
        workflow: &W,
        request: OrchestratorRequest,
        mismatch: crate::task_registry::FailureStrategy,
        close: impl FnOnce() -> Result<()>,
        log: &mut dyn FnMut(&str, &anyhow::Error),
    ) -> Result<Option<OrchestratorResponse>> {
        use crate::task_registry::FailureStrategy;
        ensure!(
            !request.instance_id.is_empty() && !request.requires_history_streaming,
            "expected hydrated orchestration"
        );
        let start = request
            .past_events
            .iter()
            .chain(&request.new_events)
            .find_map(|event| match &event.event_type {
                Some(Event::ExecutionStarted(start)) => Some(start),
                _ => None,
            })
            .context("missing execution start")?;
        let source = start.version.as_deref().unwrap_or_default();
        ensure!(
            start.name == W::NAME
                && registered(self.registry.orchestrations, W::NAME, W::VERSION)
                && self.routing.orchestration(W::NAME, source),
            "unsubscribed orchestration"
        );
        if let Some((strategy, worker)) = &self.version {
            let worker = worker.as_deref();
            let ordering = versions::compare(source, worker.unwrap_or_default());
            let reason = match strategy {
                VersionMatch::Any => None,
                VersionMatch::Strict => (!ordering.is_eq()).then_some("does not match"),
                VersionMatch::CurrentOrOlder => ordering.is_gt().then_some("is greater than"),
            };
            if let Some(reason) = reason {
                if mismatch == FailureStrategy::Reject {
                    return Ok(None);
                }
                let source = start.version.as_deref().unwrap_or("None");
                let worker = worker.unwrap_or("None");
                let details = TaskFailureDetails {
                    error_type: "VersionMismatch".into(),
                    error_message: format!(
                        "The orchestration version '{source}' {reason} the worker version '{worker}'."
                    ),
                    is_non_retriable: true,
                    ..Default::default()
                };
                let end = CompleteOrchestrationAction {
                    orchestration_status: OrchestrationStatus::Failed.into(),
                    failure_details: Some(details),
                    ..Default::default()
                };
                return Ok(Some(OrchestratorResponse {
                    instance_id: request.instance_id,
                    orchestration_trace_context: request.orchestration_trace_context,
                    actions: vec![OrchestratorAction {
                        id: 1,
                        orchestrator_action_type: Some(
                            orchestrator_action::OrchestratorActionType::CompleteOrchestration(end),
                        ),
                    }],
                    ..Default::default()
                }));
            }
        }
        dispatch_recovery::replay_with_properties(workflow, request, Ok, close, log, &|error| {
            self.owner
                .properties
                .as_deref()
                .map_or(Ok(Value::Null), |f| f(error))
        })
        .map(Some)
    }
}

struct LocalPayloadWorkflow<W> {
    inner: W,
    limits: (usize, usize),
}

impl<W: crate::executor_turns::EntityWorkflow> crate::executor_turns::EntityWorkflow
    for LocalPayloadWorkflow<W>
{
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;

    fn run(
        &self,
        ctx: &mut crate::Context<'_>,
        turn: &mut crate::executor_turns::EntityTurn,
        input: Value,
    ) -> Result<Value> {
        dispatch_recovery::set_local_limits(self.limits);
        self.inner.run(ctx, turn, input)
    }
}

impl crate::python_workflows::LocalHub {
    /// Register an entity workflow with byte limits on outgoing decision payloads.
    /// Each turn uses temporary memory storage and hydrates successful decisions
    /// before the hub delivers them. Zero selects the corresponding codec default.
    ///
    /// # Errors
    /// Rejects invalid limits and invalid entity workflow registrations.
    pub fn register_entity_workflow_with_payloads<
        W: crate::executor_turns::EntityWorkflow + 'static,
    >(
        &mut self,
        workflow: W,
        threshold: usize,
        maximum: usize,
    ) -> Result<()> {
        let store = crate::payload::MemoryStore::new(maximum);
        let limits = crate::payload::PayloadCodec::new(Some(&store), threshold, maximum)?.limits();
        self.register_entity_workflow(LocalPayloadWorkflow {
            inner: workflow,
            limits,
        })
    }
}

/// A one-shot wakeup for the local scheduler that accepted a delayed signal.
/// Return it to [LocalSignalBackend::wake] at its deadline.
#[must_use]
pub struct SignalWakeup {
    generation: Arc<()>,
    deadline: prost_types::Timestamp,
}

impl SignalWakeup {
    /// UTC instant to register with the host timer.
    #[must_use]
    pub fn deadline(&self) -> prost_types::Timestamp {
        self.deadline
    }
}

/// A local entity scheduler driven by host timer callbacks. The hub owns the
/// queued work. A callback carries only its deadline and generation identity.
pub struct LocalSignalBackend {
    hub: crate::python_workflows::LocalHub,
    generation: Arc<()>,
    now: prost_types::Timestamp,
    budget: usize,
}

impl LocalSignalBackend {
    /// Install a function registry on an empty local hub.
    ///
    /// # Errors
    /// Rejects invalid clocks, budgets and entity registrations.
    pub fn new(
        now: prost_types::Timestamp,
        budget: usize,
        registry: crate::entity_dispatch::EntityRegistry,
    ) -> Result<Self> {
        let mut hub = crate::python_workflows::LocalHub::new(now, budget)?;
        hub.entities(registry)?;
        Ok(Self {
            hub,
            generation: Arc::new(()),
            now,
            budget,
        })
    }

    /// Inspect the current generation without moving its clock.
    #[must_use]
    pub fn hub(&self) -> &crate::python_workflows::LocalHub {
        &self.hub
    }

    /// Replace the hub and invalidate all outstanding callbacks atomically.
    ///
    /// # Errors
    /// Invalid clock or registry settings leave the active generation intact.
    pub fn reset(
        &mut self,
        now: prost_types::Timestamp,
        registry: crate::entity_dispatch::EntityRegistry,
    ) -> Result<()> {
        *self = Self::new(now, self.budget, registry)?;
        Ok(())
    }

    fn is_future(&self, deadline: prost_types::Timestamp) -> bool {
        (deadline.seconds, deadline.nanos) > (self.now.seconds, self.now.nanos)
    }

    /// Queue a future signal on the current hub.
    ///
    /// # Errors
    /// Rejects missing or elapsed deadlines and invalid signal requests.
    pub fn schedule(&mut self, request: SignalEntityRequest) -> Result<SignalWakeup> {
        let deadline = request.scheduled_time.context("missing signal deadline")?;
        ensure!(
            self.is_future(deadline),
            "expected a future signal deadline"
        );
        self.hub.signal(request)?;
        Ok(SignalWakeup {
            generation: Arc::clone(&self.generation),
            deadline,
        })
    }

    /// Deliver all work through this deadline. Ignore callbacks from a reset
    /// backend or deadlines that another callback already processed.
    ///
    /// # Errors
    /// Propagates delivery failures and exhaustion of the local dispatch budget.
    pub fn wake(&mut self, wakeup: SignalWakeup) -> Result<()> {
        if Arc::ptr_eq(&self.generation, &wakeup.generation) && self.is_future(wakeup.deadline) {
            self.hub.advance_to(wakeup.deadline)?;
            self.now = wakeup.deadline;
        }
        Ok(())
    }
}

use crate::{composition::Task, python_workflows::PythonTasks};
use std::rc::Rc;

/// Bind caller-owned task objects to one replay's Python composition graph.
///
/// A cloned reference denotes another position for the same task. Different
/// allocations remain independent even when their values compare equal or
/// change after registration. Keeping a strong reference in the table prevents
/// address reuse until the replay ends. No user equality or hash code runs.
pub struct TaskObjects<T> {
    tasks: PythonTasks,
    objects: HashMap<*const T, (Rc<T>, Task)>,
}

impl<T> Default for TaskObjects<T> {
    fn default() -> Self {
        Self {
            tasks: PythonTasks::default(),
            objects: HashMap::new(),
        }
    }
}

impl<T> TaskObjects<T> {
    fn task(&self, object: &Rc<T>) -> Result<&Task> {
        self.objects
            .get(&Rc::as_ptr(object))
            .map(|(_, task)| task)
            .context("unregistered task object")
    }

    fn bind(
        &mut self,
        object: &Rc<T>,
        create: impl FnOnce(&mut PythonTasks) -> Result<Task>,
    ) -> Result<()> {
        use std::collections::hash_map::Entry;
        let Entry::Vacant(slot) = self.objects.entry(Rc::as_ptr(object)) else {
            bail!("task object already registered");
        };
        slot.insert((Rc::clone(object), create(&mut self.tasks)?));
        Ok(())
    }

    /// Register a pending completion source.
    ///
    /// # Errors
    /// Rejects a second registration of the same object.
    pub fn leaf(&mut self, object: &Rc<T>) -> Result<()> {
        self.bind(object, |tasks| Ok(tasks.leaf()))
    }

    /// Join registered objects in order, preserving repeated positions.
    ///
    /// # Errors
    /// Rejects an existing parent or unknown child before subscribing.
    pub fn when_all(&mut self, parent: &Rc<T>, children: &[Rc<T>]) -> Result<()> {
        let handles = children
            .iter()
            .map(|child| self.task(child).cloned())
            .collect::<Result<Vec<_>>>()?;
        self.bind(parent, |tasks| tasks.when_all(&handles))
    }

    /// Publish a leaf result and notify its parents.
    ///
    /// # Errors
    /// Rejects an unknown object, a join or a duplicate completion.
    pub fn complete(&mut self, object: &Rc<T>, value: Value) -> Result<()> {
        let task = self.task(object)?.clone();
        self.tasks.complete(&task, value)
    }

    /// Count pending positions in a join.
    ///
    /// # Errors
    /// Rejects unknown objects and leaves.
    pub fn pending(&self, object: &Rc<T>) -> Result<usize> {
        Ok(self.tasks.progress(self.task(object)?)?.pending)
    }

    /// Inspect completion without consuming the result.
    ///
    /// # Errors
    /// Rejects unknown objects.
    pub fn is_complete(&self, object: &Rc<T>) -> Result<bool> {
        Ok(!matches!(
            self.tasks.state(self.task(object)?)?,
            crate::composition::State::Pending
        ))
    }

    /// Read a leaf value or the ordered, nested results of a join.
    ///
    /// # Errors
    /// Rejects unknown or unfinished objects.
    pub fn result(&self, object: &Rc<T>) -> Result<Value> {
        self.tasks.result(self.task(object)?)
    }
}
