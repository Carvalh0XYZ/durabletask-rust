//! Entity operation bindings for durabletask-python and durabletask-go.
//! The SDK registry retains ownership of batch checkpoints, action rollback
//! and serialized results. See the pinned upstream licenses in licenses/.
use crate::{
    Context, EntityId, Workflow,
    entity_dispatch::{
        EntityBatch, EntityContext, EntityDispatcher, EntityRegistry, OperationFailure,
    },
    entity_locks::EntityLocks,
    payload::Payload,
    rollover::RolloverProtocol,
    wire::{
        EntityBatchRequest, EntityBatchResult, EntityOperationSignaledEvent, OrchestratorAction,
        OrchestratorEntityParameters, OrchestratorRequest, OrchestratorResponse,
        SendEntityMessageAction, StartNewOrchestrationAction, TaskFailureDetails,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message,
    },
};
use anyhow::{Context as _, Result, ensure};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    any::TypeId,
    collections::{HashMap, VecDeque},
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

#[derive(Default)]
struct Entries {
    by_type: HashMap<TypeId, HashMap<String, bool>>,
    order: VecDeque<(TypeId, String)>,
}

/// FIFO cache for the Python method signature decision. A cached false means
/// an omitted payload should invoke the method with no positional argument.
pub struct MethodCache {
    capacity: usize,
    entries: Mutex<Entries>,
}
impl Default for MethodCache {
    fn default() -> Self {
        Self::new(1024)
    }
}
impl MethodCache {
    /// Clamp a non-positive Python cache size to one.
    #[must_use]
    pub fn new(capacity: isize) -> Self {
        Self {
            capacity: capacity.max(1) as usize,
            entries: Mutex::default(),
        }
    }
    fn lock(&self) -> MutexGuard<'_, Entries> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Read a decision without changing its insertion order.
    #[must_use]
    pub fn get<T: 'static>(&self, operation: &str) -> Option<bool> {
        self.lock()
            .by_type
            .get(&TypeId::of::<T>())?
            .get(operation)
            .copied()
    }
    /// Check membership independently of the cached boolean.
    #[must_use]
    pub fn contains<T: 'static>(&self, operation: &str) -> bool {
        self.get::<T>(operation).is_some()
    }
    /// Update a method decision and evict the oldest key if necessary.
    pub fn insert<T: 'static>(&self, operation: &str, required: bool) {
        let ty = TypeId::of::<T>();
        let mut entries = self.lock();
        let methods = entries.by_type.entry(ty).or_default();
        if let Some(value) = methods.get_mut(operation) {
            *value = required;
            return;
        }
        methods.insert(operation.to_owned(), required);
        entries.order.push_back((ty, operation.to_owned()));
        if entries.order.len() > self.capacity
            && let Some((owner, name)) = entries.order.pop_front()
            && let Some(methods) = entries.by_type.get_mut(&owner)
        {
            methods.remove(&name);
            if methods.is_empty() {
                entries.by_type.remove(&owner);
            }
        }
    }
    /// Number of distinct type and method pairs.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().order.len()
    }
    /// Whether the cache has seen any method signatures.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Parameter metadata from a bound entity method, excluding its receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parameter {
    Required,
    Optional,
    Variadic,
}

/// Binding to a Python-style entity class. Keep the signature stable for
/// each Rust type. Instance state belongs to the operation context.
pub trait PythonEntity: Send + Sync + 'static {
    /// Resolve the bound method signature. None marks a missing operation.
    fn signature(&self, method: &str) -> Option<&[Parameter]>;
    /// Invoke the method with zero or one positional argument.
    ///
    /// # Errors
    /// Return a method or binding failure to roll back the current operation.
    fn invoke(&self, ctx: &mut EntityContext<'_>, args: &[Value]) -> Result<Option<Value>>;
}

/// A worker or standalone executor with one Python class registration.
pub struct PythonEntityExecutor {
    registry: EntityRegistry,
    cache: Arc<MethodCache>,
}
impl PythonEntityExecutor {
    /// Bind a class with an executor-local signature cache.
    ///
    /// # Errors
    /// Rejects an invalid entity registration.
    pub fn new(name: &str, entity: impl PythonEntity) -> Result<Self> {
        Self::with_cache(name, entity, Arc::new(MethodCache::default()))
    }
    /// Share a signature cache across registrations or executor lifetimes.
    ///
    /// # Errors
    /// Rejects an invalid entity registration.
    pub fn with_cache<T: PythonEntity>(
        name: &str,
        entity: T,
        cache: Arc<MethodCache>,
    ) -> Result<Self> {
        let mut registry = EntityRegistry::default();
        let signatures = Arc::clone(&cache);
        registry.register(name, move |ctx| {
            let operation = ctx.operation();
            let required = if let Some(required) = signatures.get::<T>(operation) {
                required
            } else {
                // Resolve user metadata outside the lock. Failed lookups are
                // not cached and never count as optional-argument methods.
                let parameters = entity.signature(operation).ok_or_else(|| {
                    OperationFailure(TaskFailureDetails {
                        error_type: "builtins.AttributeError".into(),
                        error_message: format!(
                            "Entity '{}' does not have operation '{operation}'",
                            ctx.id()
                        ),
                        ..Default::default()
                    })
                })?;
                let required = parameters.contains(&Parameter::Required);
                signatures.insert::<T>(operation, required);
                required
            };
            let input = ctx.optional_input::<Value>()?.unwrap_or_default();
            let arguments = if required || !input.is_null() {
                std::slice::from_ref(&input)
            } else {
                &[]
            };
            entity.invoke(ctx, arguments)
        })?;
        Ok(Self { registry, cache })
    }
    /// Access the signature cache used for this registration.
    #[must_use]
    pub fn cache(&self) -> &MethodCache {
        &self.cache
    }
    /// Execute one legacy entity delivery, without acknowledging the lease.
    ///
    /// # Errors
    /// Propagates registry and batch preparation failures.
    pub fn execute(&self, request: EntityBatchRequest, token: String) -> Result<EntityBatchResult> {
        self.registry.execute(request, token)
    }
    /// Execute and submit one result through the supplied completion callback.
    ///
    /// # Errors
    /// Propagates execution and submission errors without repeating a submission.
    pub fn complete(
        &self,
        request: EntityBatchRequest,
        token: String,
        submit: impl FnOnce(EntityBatchResult) -> Result<()>,
    ) -> Result<()> {
        submit(self.execute(request, token)?)
    }
}

impl EntityContext<'_> {
    /// Decode a Go state read, rejecting an absent checkpoint.
    ///
    /// # Errors
    /// Rejects missing state and malformed or incompatible JSON.
    pub fn required_state<T: DeserializeOwned>(&self) -> Result<T> {
        self.state()?.context("entity has no state")
    }
    /// Set a typed value or delete on an absent pointer. A present JSON null
    /// remains a stored value.
    ///
    /// # Errors
    /// Returns the state encoding error without changing a pending write.
    pub fn set_optional_state<T: Serialize + ?Sized>(&mut self, state: Option<&T>) -> Result<()> {
        if let Some(state) = state {
            self.set_state(state)
        } else {
            self.delete_state();
            Ok(())
        }
    }
    /// Bind optional typed input to an immediate entity signal.
    ///
    /// # Errors
    /// Propagates serialization, operation name and action ID errors.
    pub fn signal_with_input<T: Serialize + ?Sized>(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<&T>,
    ) -> Result<()> {
        self.signal(
            target,
            operation,
            input.map(serde_json::to_value).transpose()?,
            None,
        )
    }
    /// Bind optional typed input to a workflow start, clearing stale input on None.
    ///
    /// # Errors
    /// Propagates serialization and start validation errors.
    pub fn start_with_input<T: Serialize + ?Sized>(
        &mut self,
        mut start: StartNewOrchestrationAction,
        input: Option<&T>,
    ) -> Result<()> {
        if let (Some(codec), Some(value)) = (self.start_codec(), input) {
            start.input = crate::entity_dispatch::convert_operation(|| {
                codec.serialize(Some(&serde_json::to_value(value)?))
            })?;
        } else {
            Payload::from(input).write_json(&mut start.input)?;
        }
        self.start_orchestration(start)
    }
}

impl<S> EntityDispatcher<S> {
    /// Register an operation that returns no value.
    ///
    /// # Errors
    /// Rejects empty names and duplicate methods.
    pub fn void(
        &mut self,
        name: &str,
        method: impl Fn(&mut S) + Send + Sync + 'static,
    ) -> Result<()> {
        self.operation(name, move |state, _| {
            method(state);
            Ok(None::<()>)
        })
    }
    /// Register an operation returning only an error status.
    ///
    /// # Errors
    /// Rejects empty names and duplicate methods.
    pub fn fallible(
        &mut self,
        name: &str,
        method: impl Fn(&mut S) -> Result<()> + Send + Sync + 'static,
    ) -> Result<()> {
        self.operation(name, move |state, _| {
            method(state)?;
            Ok(None::<()>)
        })
    }
    /// Register an infallible result-only operation.
    ///
    /// # Errors
    /// Rejects empty names and duplicate methods.
    pub fn result<T: Serialize>(
        &mut self,
        name: &str,
        method: impl Fn(&mut S) -> T + Send + Sync + 'static,
    ) -> Result<()> {
        self.operation(name, move |state, _| Ok(Some(method(state))))
    }
}

impl<S: Default + DeserializeOwned + Serialize> EntityDispatcher<S> {
    /// Dispatch inside an existing entity handler before the batch converts
    /// errors and panics into wire failures. Results are already encoded.
    ///
    /// # Errors
    /// Propagates the original method error and state or output codec errors.
    pub fn dispatch_one(&self, ctx: &mut EntityContext<'_>) -> Result<Option<String>> {
        self.dispatch(ctx)
    }
}

/// Bind a batch-local object to a durable state receiver. Each operation
/// starts from the most recent commit. Deletion resets the initializer.
/// Failed operations discard receiver mutations but keep local object changes.
#[must_use]
pub fn object_batch<O, S, T>(
    mut object: O,
    initialize: impl Fn(&EntityContext<'_>) -> Result<S> + Send + 'static,
    mut invoke: impl FnMut(&mut O, &mut S, &EntityContext<'_>) -> Result<Option<T>> + Send + 'static,
) -> EntityBatch
where
    O: Send + 'static,
    S: Serialize + DeserializeOwned,
    T: Serialize,
{
    EntityBatch::new(move |ctx| {
        if ctx.operation().eq_ignore_ascii_case("delete") {
            ctx.delete_state();
            return Ok(None);
        }
        let mut state = match ctx.state()? {
            Some(state) => state,
            None => initialize(ctx)?,
        };
        let output = invoke(&mut object, &mut state, ctx)?;
        ctx.set_state(&state)?;
        Ok(output)
    })
}

/// Entity metadata cannot be honored by the DTS executor. The worker can
/// abandon this delivery with the same retry delay as durabletask-go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedEntityParameters(&'static str);
impl fmt::Display for UnsupportedEntityParameters {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for UnsupportedEntityParameters {}
impl UnsupportedEntityParameters {
    /// Delay before another worker attempts this delivery.
    #[must_use]
    pub fn work_item_abandon_delay(&self) -> Duration {
        Duration::from_secs(1)
    }
}

/// Absence disables entity APIs. An explicit zero reorder window enables them.
///
/// # Errors
/// Rejects missing, malformed, negative and positive reorder windows.
pub fn entity_support(
    parameters: Option<&OrchestratorEntityParameters>,
) -> Result<bool, UnsupportedEntityParameters> {
    let Some(parameters) = parameters else {
        return Ok(false);
    };
    let window = parameters
        .entity_message_reorder_window
        .ok_or(UnsupportedEntityParameters(
            "missing entity message reorder window",
        ))?;
    if !(-315_576_000_000..=315_576_000_000).contains(&window.seconds)
        || !(-999_999_999..=999_999_999).contains(&window.nanos)
        || (window.seconds > 0 && window.nanos < 0)
        || (window.seconds < 0 && window.nanos > 0)
    {
        return Err(UnsupportedEntityParameters(
            "invalid entity message reorder window",
        ));
    }
    if window.seconds < 0 || window.nanos < 0 {
        return Err(UnsupportedEntityParameters(
            "negative entity message reorder window",
        ));
    }
    if window.seconds > 0 || window.nanos > 0 {
        return Err(UnsupportedEntityParameters(
            "positive reorder windows are unsupported by DTS",
        ));
    }
    Ok(true)
}

/// Validate the worker's entity capabilities before running a Go replay turn.
///
/// # Errors
/// Propagates [UnsupportedEntityParameters] and ordinary replay errors.
pub fn go_entity_turn(
    workflow: &impl Workflow,
    request: OrchestratorRequest,
) -> Result<OrchestratorResponse> {
    entity_support(request.entity_parameters.as_ref())?;
    crate::replay_turn(workflow, request)
}

impl Context<'_> {
    /// Send a Go one-way signal within a validated entity turn. Pass the
    /// lock state created from this turn's request so held members stay protected.
    ///
    /// # Errors
    /// Rejects disabled entities, locked targets, inactive turns, bad input
    /// and history that does not confirm the same signal.
    pub fn go_signal_entity(
        &mut self,
        locks: &EntityLocks,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<()> {
        self.go_signal_entity_at(locks, target, operation, input, None)
    }

    /// Schedule a Go entity signal at the given UTC timestamp.
    ///
    /// # Errors
    /// Rejects invalid timestamps, inactive turns, locked targets or changed history.
    pub fn go_signal_entity_at(
        &mut self,
        locks: &EntityLocks,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
        scheduled_time: Option<prost_types::Timestamp>,
    ) -> Result<()> {
        locks.check_signal(target)?;
        self.signal_in_turn(target, operation, input, scheduled_time)
    }

    pub(super) fn signal_in_turn(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
        scheduled_time: Option<prost_types::Timestamp>,
    ) -> Result<()> {
        let mut encoded = None;
        Payload::from(input).write_json(&mut encoded)?;
        self.signal_encoded(target, operation, encoded, scheduled_time)
    }

    pub(super) fn signal_encoded(
        &mut self,
        target: &EntityId,
        operation: &str,
        encoded: Option<String>,
        scheduled_time: Option<prost_types::Timestamp>,
    ) -> Result<()> {
        if let Some(time) = scheduled_time {
            ensure!(
                (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
                    && (0..1_000_000_000).contains(&time.nanos),
                "invalid entity signal timestamp"
            );
        }
        ensure!(
            self.protocol == RolloverProtocol::Go && self.entities_enabled,
            "entities unsupported"
        );
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "inactive turn"
        );
        ensure!(!operation.is_empty(), "empty entity operation");
        self.locks
            .as_ref()
            .context("missing entity lock state")?
            .check_signal(target)?;
        let signal = EntityOperationSignaledEvent {
            scheduled_time,
            request_id: self.request_id()?,
            target_instance_id: Some(target.to_string()),
            operation: operation.into(),
            input: encoded,
            ..Default::default()
        };
        let id = self.next_id;
        self.next_id = id.checked_add(1).context("entity action ID overflow")?;
        let replaying = crate::delivery_tracing::replayed(self.is_replaying());
        match self.event()? {
            None => {
                self.queued_actions.push(OrchestratorAction {
                    id,
                    orchestrator_action_type: Some(Action::SendEntityMessage(
                        SendEntityMessageAction {
                            entity_message_type: Some(Message::EntityOperationSignaled(signal)),
                        },
                    )),
                });
                Ok(())
            }
            Some((recorded, Event::EntityOperationSignaled(sent)))
                if recorded == id && sent.request_id == signal.request_id =>
            {
                Ok(())
            }
            _ => self.mismatch(format!("entity signal changed at action {id}")),
        }?;
        crate::delivery_tracing::sent(id, replaying);
        Ok(())
    }
}
