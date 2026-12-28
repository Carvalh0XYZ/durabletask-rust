//! Go-style task batches, activity failure boundaries and typed wire inputs.
//! Adapted from Microsoft's durabletask-go/task and samples/externalevents.
//! Replay operations must propagate suspension to the executor with `?`.
use crate::{
    Context, EntityId,
    activity_context::{ActivityCall, ActivityContext, ActivityHost},
    composition::Task,
    failure_details::InvalidArgument,
    failure_properties::{DurableError, from_error},
    rollover::ContinueAsNew,
    task_cancel::{Scope, Scopes},
    task_registry::ChildOptions,
    wire::{ActivityRequest, ActivityResponse, TaskFailureDetails},
};
use anyhow::{Context as _, Result, ensure};
use serde::Serialize;
use serde_json::Value;
use std::{
    backtrace::Backtrace,
    cell::RefCell,
    collections::BTreeMap,
    error::Error,
    fmt,
    io::BufRead,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

/// A group of queued branches in a single replay turn. Drop on suspension.
/// The first wait runs the queued branches and selects by history order.
#[derive(Default)]
pub struct ActivityBatch {
    pending: Rc<RefCell<Vec<Task>>>,
}
impl ActivityBatch {
    /// Enqueue an activity under a cancellation scope.
    ///
    /// # Errors
    /// Rejects scopes from other executions. Scheduling errors surface at dispatch.
    pub fn spawn(
        &mut self,
        scopes: &mut Scopes<'_, '_>,
        scope: &Scope,
        name: &str,
        call: ActivityCall,
    ) -> Result<()> {
        let tasks = self.pending.clone();
        let branch = scope.clone();
        let name = name.to_owned();
        scopes.enqueue(scope, move |s| {
            let task = s.start_activity(&branch, &name, &call)?;
            tasks.borrow_mut().push(task);
            Ok(())
        })
    }
    /// Consume the next result. An empty group returns None.
    ///
    /// # Errors
    /// Propagates replay suspension, cancellation, activity and history errors.
    pub fn next(&mut self, scopes: &mut Scopes<'_, '_>) -> Result<Option<Value>> {
        scopes.run_ready()?;
        let tasks = self.pending.borrow();
        if tasks.is_empty() {
            return Ok(None);
        }
        let index = scopes.when_any(&tasks)?;
        drop(tasks);
        let task = self.pending.borrow_mut().remove(index);
        scopes.wait(&task).map(Some)
    }
    /// Join every remaining branch in completion order.
    ///
    /// # Errors
    /// Propagates [Self::next] errors.
    pub fn join(mut self, scopes: &mut Scopes<'_, '_>) -> Result<Vec<Value>> {
        let mut results = Vec::new();
        while let Some(value) = self.next(scopes)? {
            results.push(value);
        }
        Ok(results)
    }
}

/// A timer whose next chunk is dispatched only after the preceding wait succeeds.
#[must_use]
pub struct ScopedDelay {
    scope: Scope,
    task: Task,
    remaining: Duration,
    interval: Duration,
}
impl Scopes<'_, '_> {
    /// Register the first chunk immediately, leaving an opportunity to cancel.
    ///
    /// # Errors
    /// Rejects invalid intervals, inactive scopes or a mismatched timer.
    pub fn start_delay(
        &mut self,
        scope: &Scope,
        delay: Duration,
        interval: Duration,
    ) -> Result<ScopedDelay> {
        ensure!(
            !interval.is_zero() && interval <= Duration::from_secs(3 * 86400),
            "invalid scoped timer interval"
        );
        let step = delay.min(interval);
        let task = self.timer(scope, step)?;
        Ok(ScopedDelay {
            scope: scope.clone(),
            task,
            remaining: delay - step,
            interval,
        })
    }
    /// Process a repeated event channel. A stop signal is observed at the
    /// next boundary and does not interrupt an already pending receive.
    ///
    /// # Errors
    /// Propagates suspension, cancellation, invalid payloads and callback errors.
    pub fn receive_until_stop<T: serde::de::DeserializeOwned>(
        &mut self,
        scope: &Scope,
        name: &str,
        stop: &str,
        count: usize,
        mut consume: impl FnMut(T) -> Result<()>,
    ) -> Result<()> {
        ensure!(
            !name.eq_ignore_ascii_case(stop),
            "stop and data channels must differ"
        );
        let channel = self.channel::<T>(name)?;
        let stop = self.listen(scope, stop)?;
        for _ in 0..count {
            if self.is_completed(&stop)? {
                self.wait(&stop)?;
                break;
            }
            let item = self.receive(scope, &channel).map_err(|e| {
                if e.is::<serde_json::Error>() {
                    e.context("failed to decode task result")
                } else {
                    e
                }
            })?;
            consume(item)?;
        }
        Ok(())
    }
}
impl ScopedDelay {
    /// Continue until the entire delay has elapsed.
    ///
    /// # Errors
    /// Cancellation, suspension or inconsistent history stops progression.
    pub fn wait(mut self, scopes: &mut Scopes<'_, '_>) -> Result<()> {
        loop {
            scopes.wait(&self.task)?;
            if self.remaining.is_zero() {
                return Ok(());
            }
            let step = self.remaining.min(self.interval);
            self.task = scopes.timer(&self.scope, step)?;
            self.remaining -= step;
        }
    }
}
impl ChildOptions {
    /// Encode a typed child input before scheduling any work.
    ///
    /// # Errors
    /// Reports serialization errors as local [InvalidArgument] failures.
    pub fn with_input(mut self, value: &impl Serialize) -> Result<Self> {
        self.input = Some(
            serde_json::to_string(value)
                .context("failed to serialize input")
                .map_err(InvalidArgument::from)?,
        );
        Ok(self)
    }
}
impl Context<'_> {
    /// Stage a typed rollover only after successful input conversion.
    ///
    /// # Errors
    /// Rejects unencodable inputs and inactive turns.
    pub fn continue_typed(&mut self, input: &impl Serialize, keep_events: bool) -> Result<()> {
        self.continue_as_new(ContinueAsNew {
            input: Some(serde_json::to_value(input)?),
            keep_events,
            ..Default::default()
        })
    }
    /// Await a Go timer after checking that its final deadline is representable.
    ///
    /// # Errors
    /// Returns [InvalidArgument] for overflow. Propagates replay suspension and mismatches.
    pub fn checked_timer(&mut self, delay_ns: i64, limit_ns: i64) -> Result<()> {
        let now = self.step_clock()?;
        let deadline =
            i128::from(now.seconds) * 1_000_000_000 + i128::from(now.nanos) + i128::from(delay_ns);
        if !(-62_135_596_800_000_000_000i128..253_402_300_800_000_000_000i128).contains(&deadline)
            || limit_ns < 0
        {
            return Err(InvalidArgument::from(anyhow::anyhow!(
                "invalid timer interval or deadline"
            ))
            .into());
        }
        self.timer_with_limit(delay_ns, limit_ns)
    }
}

/// Caller-side cancellation signal for a completion wait and its input reader.
/// Subscribers observe the first read or raise failure, including its cause.
pub struct EventInput(watch::Sender<Option<Arc<anyhow::Error>>>);
impl Default for EventInput {
    fn default() -> Self {
        Self(watch::channel(None).0)
    }
}
impl EventInput {
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<Option<Arc<anyhow::Error>>> {
        self.0.subscribe()
    }
    /// Read one name, then invoke the host-supplied event sender. Errors
    /// interrupt subscribed completion waits. Successful input leaves them live.
    pub fn read_and_raise(
        &self,
        mut input: impl BufRead,
        raise: impl FnOnce(&Self, &str) -> Result<()>,
    ) {
        let mut read = || -> Result<String> {
            let mut line = String::new();
            if input.read_line(&mut line)? == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            ensure!(
                line.split_whitespace().count() == 1,
                "expected a single name"
            );
            Ok(line)
        };
        if let Err(error) = read()
            .context("failed to read input")
            .and_then(|s| raise(self, s.trim()).context("failed to raise event"))
        {
            self.0.send_if_modified(|cause| {
                if cause.is_some() {
                    return false;
                }
                *cause = Some(Arc::new(error));
                true
            });
        }
    }
}

/// Durable failure markers used to classify scheduler responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCategory {
    NotRegistered,
    VersionMismatch,
}
impl DurableError {
    #[must_use]
    pub fn category(&self) -> Option<FailureCategory> {
        match self {
            Self::StrictVersionMismatch { .. } => Some(FailureCategory::VersionMismatch),
            Self::TaskFailed { details, .. } => match details.error_type.as_str() {
                "ActivityTaskNotFound" | "OrchestratorTaskNotFound" => {
                    Some(FailureCategory::NotRegistered)
                }
                "VersionMismatch" => Some(FailureCategory::VersionMismatch),
                _ => None,
            },
        }
    }
    #[must_use]
    pub fn non_retriable(&self) -> bool {
        match self {
            Self::TaskFailed { details, .. } => details.is_non_retriable,
            Self::StrictVersionMismatch { .. } => true,
        }
    }
}
/// A failed entity operation retaining the original wire details.
#[derive(Debug)]
pub struct EntityFailure {
    pub entity: EntityId,
    pub operation: String,
    pub details: TaskFailureDetails,
}
impl fmt::Display for EntityFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Operation '{}' of entity '{}' failed: {}",
            self.operation, self.entity, self.details.error_message
        )
    }
}
impl Error for EntityFailure {}

fn bounded(mut text: String) -> String {
    let end = text.floor_char_boundary(16 * 1024);
    text.truncate(end);
    text
}
impl ActivityHost<'_> {
    /// Run one routed activity and its property provider inside a single
    /// unwind boundary. Never traverse a panic payload as an error chain.
    ///
    /// # Errors
    /// Rejects missing activity identity. Application and encoding errors
    /// produce an activity failure response.
    pub fn execute_checked<T: Serialize>(
        &self,
        request: ActivityRequest,
        handler: impl FnOnce(&ActivityContext<'_>, Value) -> Result<T>,
        mut properties: impl FnMut(&(dyn Error + 'static)) -> BTreeMap<String, Value>,
    ) -> Result<ActivityResponse> {
        let instance_id = request
            .orchestration_instance
            .as_ref()
            .context("missing instance")?
            .instance_id
            .clone();
        let task_id = request.task_id;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut failure = None;
            let mut response = self.execute(request, |ctx, input| {
                let outcome = handler(ctx, input).and_then(|v| Ok(serde_json::to_value(v)?));
                if let Err(error) = &outcome {
                    failure = Some(from_error(error, &mut properties));
                    return Ok(Value::Null);
                }
                outcome
            })?;
            if failure.is_some() {
                response.result = None;
                response.failure_details = failure;
            }
            Ok(response)
        }));
        match result {
            Ok(response) => response,
            Err(payload) => {
                let detail = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("unknown panic");
                Ok(ActivityResponse {
                    instance_id,
                    task_id,
                    failure_details: Some(TaskFailureDetails {
                        error_type: "TaskActivityPanic".into(),
                        error_message: bounded(format!("panic: {detail}")),
                        stack_trace: Some(bounded(
                            std::backtrace::Backtrace::force_capture().to_string(),
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }
        }
    }
}

use crate::{
    channel_selection::{Branch, Choice, Selections},
    channels::Selected,
};
impl Scopes<'_, '_> {
    /// Select scoped activity, event and timer tasks alongside local channels.
    /// Every task case belongs to this scope collection. Local cases belong
    /// to the supplied selection engine. The callback runs only on commitment.
    ///
    /// # Errors
    /// Rejects invalid handles, deadlock and canceled selections. Propagates
    /// suspension while waiting for the first durable outcome.
    pub fn select_scoped<T: Clone, C: std::borrow::Borrow<Choice<T>>, R>(
        &mut self,
        local: &mut Selections<T>,
        branch: &Branch,
        cases: &[C],
        selected: impl FnOnce(usize, &Selected<T>) -> R,
    ) -> Result<R> {
        let mut durable = Vec::new();
        let mut proxies = Vec::new();
        let mut choices = Vec::with_capacity(cases.len());
        let mut ready = false;
        for case in cases {
            match std::borrow::Borrow::<Choice<T>>::borrow(case) {
                Choice::Task(task) => {
                    ready |= self.is_completed(task)?;
                    let proxy = local.leaf();
                    proxies.push(proxy.clone());
                    durable.push(task.clone());
                    choices.push(Choice::Task(proxy));
                }
                other => choices.push(other.clone()),
            }
        }
        // A recorded result precedes a new local rendezvous. Do not read
        // further history unless the local engine actually blocks.
        if ready {
            let winner = self.when_any(&durable)?;
            local.record(&proxies[winner], Ok(Value::Null))?;
        }
        let wait = local.select(branch, &choices)?;
        if wait.outcome().is_none() {
            if durable.is_empty() {
                local.finish_local()?;
            }
            let winner = self.when_any(&durable)?;
            local.record(&proxies[winner], Ok(Value::Null))?;
        }
        match wait.outcome().context("selection did not settle")? {
            Ok((which, effect)) => Ok(selected(*which, effect)),
            Err(error) => Err((*error).into()),
        }
    }
}

/// Convert typed checkpoint data inside the same unwind boundary as workflow
/// output. Use this from a Turn::on_limit handler.
///
/// # Errors
/// Returns encoding errors or a captured finalization panic.
pub fn checkpoint_value(value: impl Serialize) -> Result<Option<Value>> {
    match catch_unwind(AssertUnwindSafe(|| serde_json::to_value(value))) {
        Ok(encoded) => Ok(Some(encoded?)),
        Err(payload) => Err(FinalizationPanic(panic_details(payload.as_ref())).into()),
    }
}

#[derive(Debug)]
pub(crate) struct FinalizationPanic(pub(crate) TaskFailureDetails);
impl fmt::Display for FinalizationPanic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.error_message)
    }
}
impl Error for FinalizationPanic {}

pub(crate) fn panic_details(payload: &(dyn std::any::Any + Send)) -> TaskFailureDetails {
    panic_with_trace(payload, Backtrace::force_capture())
}

fn panic_with_trace(payload: &(dyn std::any::Any + Send), trace: Backtrace) -> TaskFailureDetails {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic");
    TaskFailureDetails {
        error_type: "OrchestratorPanic".into(),
        error_message: bounded(format!("panic: {message}")),
        stack_trace: Some(bounded(trace.to_string())),
        ..Default::default()
    }
}

use crate::entity_dispatch::{EntityBatch, EntityContext, EntityDispatcher};

/// A state method in a statically declared or dynamically discovered entity.
pub type EntityMethod<S> = fn(&mut S, &mut EntityContext<'_>) -> Result<Option<Value>>;
/// A method with a batch-local object and a separate durable state receiver.
pub type ObjectMethod<O, S> = fn(&mut O, &mut S, &EntityContext<'_>) -> Result<Option<Value>>;

fn method_table<M: Copy>(owner: &str, methods: &[(&str, M)]) -> Result<BTreeMap<String, M>> {
    let mut names = methods.to_vec();
    names.sort_unstable_by_key(|(name, _)| *name);
    let mut table = BTreeMap::new();
    for (name, method) in names {
        ensure!(!name.is_empty(), "empty entity operation");
        if let Some((previous, _)) = table.insert(crate::lower_invariant(name), (name, method)) {
            anyhow::bail!(
                "{owner} found case-insensitive operation collision between {previous} and {name}"
            );
        }
    }
    Ok(table
        .into_iter()
        .map(|(key, (_, method))| (key, method))
        .collect())
}

fn dispatcher<S: Default + 'static>(
    methods: &[(&str, EntityMethod<S>)],
) -> Result<EntityDispatcher<S>> {
    let mut dispatcher = EntityDispatcher::default();
    for (name, method) in method_table("NewEntityFor", methods)? {
        dispatcher.task_method(&name, method)?;
    }
    Ok(dispatcher)
}
thread_local! {
    // Dispatch can nest. Resolve symbols outside the panic hook.
    static ENTITY_FRAMES: RefCell<Vec<Option<Backtrace>>> = const { RefCell::new(Vec::new()) };
}

/// Call from the host's panic hook to include the panicking method in entity
/// failure details. This preserves the host's choice of panic reporter.
/// A trace may include source paths in history. Only enable it if appropriate.
pub fn record_entity_panic() {
    let _ = ENTITY_FRAMES.try_with(|frames| {
        if let Ok(mut frames) = frames.try_borrow_mut()
            && let Some(slot) = frames.last_mut()
        {
            *slot = Some(Backtrace::force_capture());
        }
    });
}

impl<S: Default + 'static> EntityDispatcher<S> {
    /// Register a typed callback with per-operation panic diagnostics.
    /// Pass the method directly to retain its Rust path before pointer coercion.
    /// Without [record_entity_panic], the trace starts at the recovery boundary.
    ///
    /// # Errors
    /// Rejects empty or duplicate operation names.
    pub fn task_method<F, T>(&mut self, name: &str, method: F) -> Result<()>
    where
        F: Fn(&mut S, &mut EntityContext<'_>) -> Result<Option<T>> + Send + Sync + 'static,
        T: Serialize,
    {
        self.operation(name, move |state, ctx| {
            ENTITY_FRAMES.with(|frames| frames.borrow_mut().push(None));
            let result = catch_unwind(AssertUnwindSafe(|| method(state, ctx)));
            let site = ENTITY_FRAMES.with(|frames| frames.borrow_mut().pop().flatten());
            match result {
                Ok(result) => result,
                Err(payload) => {
                    let mut details = panic_with_trace(
                        payload.as_ref(),
                        site.unwrap_or_else(Backtrace::force_capture),
                    );
                    details.error_type = "EntityOperationPanic".into();
                    details.error_message =
                        bounded(format!("entity operation {}", details.error_message));
                    let trace = details.stack_trace.take().unwrap_or_default();
                    details.stack_trace = Some(bounded(format!(
                        "handler {} (operation {})\n{trace}",
                        std::any::type_name::<F>(),
                        ctx.operation()
                    )));
                    Err(crate::entity_dispatch::OperationFailure(details).into())
                }
            }
        })
    }

    /// Build a dispatcher from a fixed method declaration. For dynamic methods
    /// use [bind_entity_batch] so setup errors release acquired resources.
    ///
    /// # Panics
    /// Panics for invalid static declarations, including case collisions.
    #[must_use]
    pub fn from_methods(methods: &[(&str, EntityMethod<S>)]) -> Self {
        dispatcher(methods).unwrap_or_else(|error| panic!("{error}"))
    }
}

/// Bind dynamically discovered operations and close the acquired resources on
/// setup failure or once the entity registry finishes the batch.
///
/// # Errors
/// Returns invalid method declarations with any cleanup failure attached.
pub fn bind_entity_batch<S>(
    methods: &[(&str, EntityMethod<S>)],
    close: impl FnOnce() -> Result<()> + Send + 'static,
) -> Result<EntityBatch>
where
    S: Default + serde::de::DeserializeOwned + Serialize + 'static,
{
    let dispatcher = match dispatcher(methods) {
        Ok(dispatcher) => dispatcher,
        Err(error) => {
            return match close() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(error.context(format!("batch cleanup failed: {cleanup}"))),
            };
        }
    };
    Ok(EntityBatch::new(move |ctx| -> Result<Option<Value>> {
        Ok(dispatcher
            .dispatch_one(ctx)?
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?)
    })
    .with_close(close))
}

impl crate::task_registry::TaskRegistry {
    /// Register a static method table and create a fresh object per delivery.
    /// The factory returns the local object and its cleanup callback.
    ///
    /// # Panics
    /// Invalid static declarations, including case collisions, panic before
    /// registration or resource acquisition.
    ///
    /// # Errors
    /// Rejects invalid or duplicate entity registrations.
    pub fn add_object_factory<O, S, C>(
        &mut self,
        name: &str,
        methods: &[(&str, ObjectMethod<O, S>)],
        create: impl Fn(&EntityId) -> Result<(O, C)> + Send + Sync + 'static,
    ) -> Result<()>
    where
        O: Send + 'static,
        S: Default + Serialize + serde::de::DeserializeOwned + 'static,
        C: FnOnce() -> Result<()> + Send + 'static,
    {
        let table = Arc::new(
            method_table("entity object", methods).unwrap_or_else(|error| panic!("{error}")),
        );
        self.entities.register_factory(name, move |id| {
            let (object, close) = create(id)?;
            let table = Arc::clone(&table);
            Ok(crate::entity_turns::object_batch(
                object,
                |_| Ok(S::default()),
                move |obj, state, ctx| {
                    let method = table
                        .get(&crate::lower_invariant(ctx.operation()))
                        .with_context(|| {
                            format!("entity does not support operation {:?}", ctx.operation())
                        })?;
                    method(obj, state, ctx)
                },
            )
            .with_close(close))
        })
    }
}

/// Independent budgets for the external events sample. Only the event wait
/// is a durable timer. The host deadline applies to the caller's future.
#[derive(Debug, Clone, Copy)]
pub struct ExternalEventTimeouts {
    /// Maximum duration of the host operation.
    pub host_timeout: Duration,
    /// Maximum wait for the Name event.
    pub name_timeout: Duration,
}
impl Default for ExternalEventTimeouts {
    fn default() -> Self {
        Self {
            host_timeout: Duration::from_secs(300),
            name_timeout: Duration::from_secs(30),
        }
    }
}
impl ExternalEventTimeouts {
    /// Bound a caller's completion wait without changing orchestration time.
    ///
    /// # Errors
    /// Returns Elapsed when the host timeout expires.
    pub async fn host<F: Future>(
        &self,
        operation: F,
    ) -> Result<F::Output, tokio::time::error::Elapsed> {
        tokio::time::timeout(self.host_timeout, operation).await
    }

    /// Wait for the Name event in the orchestration.
    ///
    /// # Errors
    /// Propagates suspension, replay mismatch, expiration and malformed payloads.
    pub fn wait_for_name(&self, ctx: &mut Context<'_>) -> Result<String> {
        let (_, name) = ctx
            .wait_any_event(&["Name"], self.name_timeout)?
            .context("name event timed out")?;
        Ok(serde_json::from_value(name)?)
    }
}

// JSON used by durabletask-go/api/{orchestration,failure}.go. Keep payload
// strings opaque. They may be encoded by an application converter.
mod metadata {
    use crate::{
        Metadata,
        wire::{OrchestrationState, TaskFailureDetails},
    };
    use anyhow::{Context as _, Result, ensure};
    use prost_types::{Timestamp, Value as Property, value::Kind};
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    use std::collections::HashMap;

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Record {
        #[serde(flatten)]
        identity: Metadata,
        name: String,
        created_at: String,
        last_updated_at: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        version: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        execution_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_instance_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scheduled_start_at: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        completed_at: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        serialized_input: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        serialized_output: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        serialized_custom_status: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_details: Option<Failure>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        tags: HashMap<String, String>,
    }
    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Failure {
        #[serde(rename = "type")]
        kind: String,
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        stack_trace: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_non_retriable: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        inner_failure: Option<Box<Failure>>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        properties: HashMap<String, Value>,
    }
    fn present(value: &Option<String>) -> Option<String> {
        value.as_ref().filter(|v| !v.is_empty()).cloned()
    }
    fn property(value: Value) -> Result<Property> {
        Ok(match value {
            Value::Null => Kind::NullValue(0).into(),
            Value::Bool(b) => b.into(),
            Value::Number(n) => n.as_f64().context("invalid property number")?.into(),
            Value::String(s) => s.into(),
            Value::Array(items) => items
                .into_iter()
                .map(property)
                .collect::<Result<Vec<_>>>()?
                .into(),
            Value::Object(map) => Kind::StructValue(prost_types::Struct {
                fields: map
                    .into_iter()
                    .map(|(key, v)| Ok((key, property(v)?)))
                    .collect::<Result<_>>()?,
            })
            .into(),
        })
    }
    impl Failure {
        fn read(details: &TaskFailureDetails, depth: usize) -> Result<Self> {
            ensure!(depth < 32, "failure details exceed the maximum depth of 32");
            Ok(Self {
                kind: details.error_type.clone(),
                message: details.error_message.clone(),
                stack_trace: present(&details.stack_trace),
                is_non_retriable: details.is_non_retriable,
                inner_failure: details
                    .inner_failure
                    .as_deref()
                    .map(|next| Self::read(next, depth + 1).map(Box::new))
                    .transpose()?,
                properties: details
                    .to_json_properties()
                    .map(serde_json::from_value)
                    .transpose()?
                    .unwrap_or_default(),
            })
        }
        fn into_wire(self, depth: usize) -> Result<TaskFailureDetails> {
            ensure!(depth < 32, "failure details exceed the maximum depth of 32");
            Ok(TaskFailureDetails {
                error_type: self.kind,
                error_message: self.message,
                stack_trace: self.stack_trace,
                is_non_retriable: self.is_non_retriable,
                inner_failure: self
                    .inner_failure
                    .map(|next| next.into_wire(depth + 1).map(Box::new))
                    .transpose()?,
                properties: self
                    .properties
                    .into_iter()
                    .map(|(key, v)| Ok((key, property(v)?)))
                    .collect::<Result<_>>()?,
            })
        }
    }
    fn timestamp(value: Timestamp) -> Result<String> {
        ensure!(
            (-62135596800..=253402300799).contains(&value.seconds)
                && (0..1_000_000_000).contains(&value.nanos),
            "invalid metadata timestamp"
        );
        Ok(value.to_string())
    }
    impl OrchestrationState {
        /// Serialize the Go orchestration metadata JSON contract.
        ///
        /// # Errors
        /// Rejects missing creation or update times, invalid timestamps,
        /// excessive failure depth and JSON conversion errors.
        pub fn to_go_metadata_json(&self) -> Result<Vec<u8>> {
            Ok(serde_json::to_vec(&Record {
                identity: Metadata {
                    id: self.instance_id.clone(),
                    status: self.orchestration_status,
                },
                name: self.name.clone(),
                created_at: timestamp(self.created_timestamp.context("missing createdAt")?)?,
                last_updated_at: timestamp(
                    self.last_updated_timestamp
                        .context("missing lastUpdatedAt")?,
                )?,
                scheduled_start_at: self.scheduled_start_timestamp.map(timestamp).transpose()?,
                completed_at: self.completed_timestamp.map(timestamp).transpose()?,
                version: present(&self.version),
                execution_id: present(&self.execution_id),
                parent_instance_id: present(&self.parent_instance_id),
                serialized_input: present(&self.input),
                serialized_output: present(&self.output),
                serialized_custom_status: present(&self.custom_status),
                failure_details: self
                    .failure_details
                    .as_ref()
                    .map(|d| Failure::read(d, 0))
                    .transpose()?,
                tags: self.tags.clone(),
            })?)
        }

        /// Read Go orchestration metadata without decoding application payloads.
        ///
        /// # Errors
        /// Rejects incomplete JSON, unknown status names, malformed timestamps,
        /// invalid properties and failure chains longer than 32 frames.
        pub fn from_go_metadata_json(bytes: &[u8]) -> Result<Self> {
            let record: Record = serde_json::from_slice(bytes)?;
            Ok(Self {
                instance_id: record.identity.id,
                name: record.name,
                orchestration_status: record.identity.status,
                created_timestamp: Some(record.created_at.parse()?),
                last_updated_timestamp: Some(record.last_updated_at.parse()?),
                scheduled_start_timestamp: record
                    .scheduled_start_at
                    .map(|s| s.parse())
                    .transpose()?,
                completed_timestamp: record.completed_at.map(|s| s.parse()).transpose()?,
                version: record.version,
                execution_id: record.execution_id,
                parent_instance_id: record.parent_instance_id,
                input: record.serialized_input,
                output: record.serialized_output,
                custom_status: record.serialized_custom_status,
                failure_details: record.failure_details.map(|d| d.into_wire(0)).transpose()?,
                tags: record.tags,
            })
        }
    }
}
