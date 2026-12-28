//! Synchronous entity dispatch for legacy and DTS worker requests.
//!
//! Each operation commits its serialized state and actions together. Failed
//! operations leave the preceding commit intact. Only the returned completion
//! belongs on the wire. Keep other side effects out of handlers because the
//! scheduler can redeliver work.
//!
//! # Examples
//!
//! ```
//! # use durabletask::entity_dispatch::{EntityDispatcher, EntityRegistry};
//! # use durabletask::wire::{EntityBatchRequest, OperationRequest};
//! # fn main() -> anyhow::Result<()> {
//! let mut counter = EntityDispatcher::<i64>::default();
//! counter.required("add", |state, _, amount: i64| {
//!     *state += amount;
//!     Ok(Some(*state))
//! })?;
//! let mut registry = EntityRegistry::default();
//! registry.register_typed("counter", counter)?;
//! let request = EntityBatchRequest {
//!     instance_id: "@counter@A".into(),
//!     operations: vec![OperationRequest {
//!         operation: "Add".into(),
//!         input: Some("3".into()),
//!         ..Default::default()
//!     }],
//!     ..Default::default()
//! };
//! let result = registry.execute(request, "token".into())?;
//! assert_eq!(result.entity_state.as_deref(), Some("3"));
//! # Ok(())
//! # }
//! ```

use crate::{
    EntityId, lower_invariant,
    wire::{
        EntityBatchRequest, EntityBatchResult, EntityRequest, OperationAction, OperationInfo,
        OperationRequest, OperationResult, OperationResultFailure, OperationResultSuccess,
        OrchestrationInstance, SendSignalAction, StartNewOrchestrationAction, TaskFailureDetails,
        history_event::EventType as Event, operation_action::OperationActionType as Action,
        operation_result::ResultType as Outcome,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use prost_types::{Timestamp, value::Kind};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{HashMap, hash_map::Entry},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, OnceLock},
    time::SystemTime,
};
use uuid::Uuid;

// durabletask-go task/entity.go and internal/helpers/entity.go.
const START_NAMESPACE: Uuid = Uuid::from_u128(0xbd4e8d71_45f8_5f6d_a302_b9a785e665c6);

fn signal_property(request_id: &str) -> String {
    format!("__durabletask.entity.signal.{request_id}")
}

impl EntityRequest {
    /// Convert a DTS delivery into an ordered batch and its response destinations.
    ///
    /// # Errors
    /// Rejects invalid entity IDs, invalid request UUIDs, unsupported history
    /// events and calls without a parent instance before any handler runs.
    pub fn into_batch(self) -> Result<(EntityBatchRequest, Vec<OperationInfo>)> {
        self.instance_id
            .parse::<EntityId>()
            .context("invalid entity instance ID")?;
        let count = self.operation_requests.len();
        let mut batch = EntityBatchRequest {
            instance_id: self.instance_id,
            entity_state: self.entity_state,
            operations: Vec::with_capacity(count),
            ..Default::default()
        };
        let mut infos = Vec::with_capacity(count);
        for event in self.operation_requests {
            let (operation, request_id, input, response_destination) = match event.event_type {
                Some(Event::EntityOperationSignaled(e)) => {
                    Uuid::parse_str(&e.request_id).context("invalid entity signal request ID")?;
                    batch.properties.insert(
                        signal_property(&e.request_id),
                        prost_types::Value {
                            kind: Some(Kind::BoolValue(true)),
                        },
                    );
                    (e.operation, e.request_id, e.input, None)
                }
                Some(Event::EntityOperationCalled(e)) => {
                    Uuid::parse_str(&e.request_id).context("invalid entity call request ID")?;
                    let parent = e
                        .parent_instance_id
                        .filter(|id| !id.is_empty())
                        .context("entity call is missing its response destination")?;
                    let destination = OrchestrationInstance {
                        instance_id: parent,
                        execution_id: e.parent_execution_id,
                    };
                    (e.operation, e.request_id, e.input, Some(destination))
                }
                _ => bail!("unsupported entity operation history event"),
            };
            batch.operations.push(OperationRequest {
                operation,
                request_id: request_id.clone(),
                input,
                trace_context: None,
            });
            infos.push(OperationInfo {
                request_id,
                response_destination,
            });
        }
        Ok((batch, infos))
    }
}

// The checkpoint stays borrowed until the operation and its output have succeeded.
#[derive(Debug)]
enum Write {
    Unchanged,
    Replace(String),
    Delete,
}

type StartCodec<'a> = &'a (dyn crate::python_codec::DataConverter<Value> + Sync);

#[derive(Clone, Copy)]
struct StartInput<'a>(Option<StartCodec<'a>>);

impl std::fmt::Debug for StartInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartInput").finish_non_exhaustive()
    }
}

/// A view of one operation with a private pending write and queued actions.
#[derive(Debug)]
#[non_exhaustive]
pub struct EntityContext<'a> {
    id: &'a EntityId,
    request: &'a OperationRequest,
    signal: bool,
    started: Timestamp,
    committed: &'a Checkpoint,
    write: Write,
    actions: &'a mut Vec<OperationAction>,
    start_input: StartInput<'a>,
}

impl EntityContext<'_> {
    pub(crate) fn start_codec(&self) -> Option<StartCodec<'_>> {
        self.start_input.0
    }

    /// Return the normalized entity identity with the original key.
    #[must_use]
    pub fn id(&self) -> &EntityId {
        self.id
    }

    /// Return the caller's original operation spelling.
    #[must_use]
    pub fn operation(&self) -> &str {
        &self.request.operation
    }

    /// Return the request identifier without reformatting it.
    #[must_use]
    pub fn request_id(&self) -> &str {
        &self.request.request_id
    }

    /// Report whether this invocation is a one-way signal.
    #[must_use]
    pub fn is_signal(&self) -> bool {
        self.signal
    }

    /// Return the operation start time used for all outgoing actions.
    #[must_use]
    pub fn current_time(&self) -> Timestamp {
        self.started
    }

    /// Distinguish a supplied payload, including JSON null, from an omitted argument.
    #[must_use]
    pub fn has_input(&self) -> bool {
        self.request.input.is_some()
    }

    /// Decode a required input as JSON.
    ///
    /// # Errors
    /// Fails on absent, malformed or incompatible input.
    pub fn input<T: DeserializeOwned>(&self) -> Result<T> {
        self.optional_input()?
            .context("entity operation expected an input value")
    }

    /// Decode an input only when its wrapper is present.
    ///
    /// # Errors
    /// Fails on malformed JSON or a type mismatch.
    pub fn optional_input<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        self.request
            .input
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .context("failed to deserialize entity input")
    }

    /// Report whether a state payload exists, including a serialized JSON null.
    #[must_use]
    pub fn has_state(&self) -> bool {
        match self.write {
            Write::Unchanged => self.committed.wire.is_some(),
            Write::Replace(_) => true,
            Write::Delete => false,
        }
    }

    /// Borrow the current JSON state. If conversion fails, return the original
    /// wire value for inspection. Use [Self::state] for a checked read.
    #[must_use]
    pub fn raw_state(&self) -> Option<&str> {
        self.checked_state()
            .unwrap_or(self.committed.wire.as_deref())
    }

    pub(crate) fn checked_state(&self) -> Result<Option<&str>> {
        Ok(match &self.write {
            Write::Unchanged => self.committed.read(self.start_input.0)?,
            Write::Replace(raw) => Some(raw),
            Write::Delete => None,
        })
    }

    /// Decode a fresh state value, leaving the original payload intact.
    ///
    /// # Errors
    /// Fails if the current state cannot be decoded as the requested JSON type.
    pub fn state<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        self.checked_state()?
            .map(serde_json::from_str)
            .transpose()
            .context("failed to deserialize entity state")
    }

    /// Serialize a replacement immediately. Use [`Self::delete_state`] to clear it.
    ///
    /// # Errors
    /// A serialization failure leaves any earlier write intact.
    pub fn set_state<T: Serialize + ?Sized>(&mut self, state: &T) -> Result<()> {
        let raw = serde_json::to_string(state).context("failed to serialize entity state")?;
        self.write = Write::Replace(raw);
        Ok(())
    }

    /// Replace the raw payload verbatim. An empty string deletes it.
    pub fn set_raw_state(&mut self, raw: impl Into<String>) {
        let raw = raw.into();
        self.write = if raw.is_empty() {
            Write::Delete
        } else {
            Write::Replace(raw)
        };
    }

    /// Remove state and suppress automatic saving of a typed receiver.
    pub fn delete_state(&mut self) {
        self.write = Write::Delete;
    }

    /// Queue an immediate or scheduled signal for a successful operation.
    ///
    /// # Errors
    /// Rejects an empty operation, invalid schedule or exhausted action IDs.
    pub fn signal(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<Value>,
        scheduled_time: Option<Timestamp>,
    ) -> Result<()> {
        ensure!(
            !operation.is_empty(),
            "entity operation name must not be empty"
        );
        validate_schedule(scheduled_time)?;
        let id = self.next_id()?;
        self.actions.push(OperationAction {
            id,
            operation_action_type: Some(Action::SendSignal(SendSignalAction {
                instance_id: target.to_string(),
                name: operation.into(),
                input: input.map(|v| v.to_string()),
                scheduled_time,
                request_time: Some(self.started),
                ..Default::default()
            })),
        });
        Ok(())
    }

    /// Queue a workflow start with pre-serialized input and an optional instance ID.
    ///
    /// An empty ID selects the Go SDK's deterministic UUID based on the entity,
    /// request and action position. The operation supplies the request time.
    ///
    /// # Errors
    /// Rejects empty names, reserved entity IDs, invalid schedules and exhausted action IDs.
    pub fn start_orchestration(&mut self, mut action: StartNewOrchestrationAction) -> Result<()> {
        ensure!(
            !action.name.is_empty(),
            "orchestration name must not be empty"
        );
        validate_schedule(action.scheduled_time)?;
        let id = self.next_id()?;
        if action.instance_id.is_empty() {
            let seed = format!("{}|{}|{id}|start", self.id, self.request_id());
            action.instance_id = Uuid::new_v5(&START_NAMESPACE, seed.as_bytes())
                .simple()
                .to_string();
        } else {
            ensure!(
                action.instance_id.parse::<EntityId>().is_err(),
                "reserved entity ID"
            );
        }
        action.request_time = Some(self.started);
        self.actions.push(OperationAction {
            id,
            operation_action_type: Some(Action::StartNewOrchestration(action)),
        });
        Ok(())
    }

    fn next_id(&self) -> Result<i32> {
        i32::try_from(self.actions.len()).context("entity action ID overflow")
    }
}

fn validate_schedule(time: Option<Timestamp>) -> Result<()> {
    if let Some(t) = time {
        ensure!(
            (-62_135_596_800..=253_402_300_799).contains(&t.seconds)
                && (0..1_000_000_000).contains(&t.nanos)
                && (t.seconds != -62_135_596_800 || t.nanos != 0),
            "invalid scheduled time"
        );
    }
    Ok(())
}

type Output = Result<Option<String>>;
type Method<S> = dyn Fn(&mut S, &mut EntityContext<'_>) -> Output + Send + Sync;
type Handler = dyn FnMut(&mut EntityContext<'_>) -> Output + Send;
type Factory = dyn Fn(&EntityId) -> Result<EntityBatch> + Send + Sync;

fn encode<T: Serialize>(output: Option<T>) -> Output {
    output
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .context("failed to serialize entity result")
}

/// Case-insensitive operations on a JSON receiver recreated from each commit.
///
/// A missing receiver uses [`Default`]. A successful method saves the receiver
/// unless it explicitly wrote or deleted state. An unregistered `delete`
/// removes state without reading it, even when the stored value is unreadable.
/// This differs from Go’s typed dispatcher, which decodes the receiver first.
/// Other unknown operations fail individually.
#[derive(Default)]
#[non_exhaustive]
pub struct EntityDispatcher<S> {
    methods: HashMap<String, Box<Method<S>>>,
}

impl<S> EntityDispatcher<S> {
    /// Register a method that can inspect the entire context.
    ///
    /// # Errors
    /// Rejects empty or duplicate operation names after invariant case folding.
    pub fn operation<T: Serialize>(
        &mut self,
        name: &str,
        method: impl Fn(&mut S, &mut EntityContext<'_>) -> Result<Option<T>> + Send + Sync + 'static,
    ) -> Result<()> {
        ensure!(!name.is_empty(), "empty entity operation");
        let Entry::Vacant(slot) = self.methods.entry(lower_invariant(name)) else {
            bail!("entity operation {name:?} already registered")
        };
        slot.insert(Box::new(move |state, ctx| encode(method(state, ctx)?)));
        Ok(())
    }

    /// Bind a required JSON argument before invoking the method.
    ///
    /// # Errors
    /// Returns the registration errors from [`Self::operation`].
    pub fn required<I: DeserializeOwned, T: Serialize>(
        &mut self,
        name: &str,
        method: impl Fn(&mut S, &mut EntityContext<'_>, I) -> Result<Option<T>> + Send + Sync + 'static,
    ) -> Result<()> {
        self.operation(name, move |state, ctx| {
            let input = ctx.input()?;
            method(state, ctx, input)
        })
    }

    /// Bind an optional argument, distinguishing absence from a JSON null.
    ///
    /// # Errors
    /// Returns the registration errors from [`Self::operation`].
    pub fn optional<I: DeserializeOwned, T: Serialize>(
        &mut self,
        name: &str,
        method: impl Fn(&mut S, &mut EntityContext<'_>, Option<I>) -> Result<Option<T>>
        + Send
        + Sync
        + 'static,
    ) -> Result<()> {
        self.operation(name, move |state, ctx| {
            let input = ctx.optional_input()?;
            method(state, ctx, input)
        })
    }
}

impl<S: Default + DeserializeOwned + Serialize> EntityDispatcher<S> {
    pub(crate) fn dispatch(&self, ctx: &mut EntityContext<'_>) -> Output {
        let name = lower_invariant(ctx.operation());
        let Some(method) = self.methods.get(&name) else {
            if name == "delete" {
                ctx.delete_state();
                return Ok(None);
            }
            bail!("entity does not support operation {:?}", ctx.operation())
        };
        let mut state = ctx.state::<S>()?.unwrap_or_default();
        let output = method(&mut state, ctx)?;
        if matches!(ctx.write, Write::Unchanged) {
            ctx.set_state(&state)?;
        }
        Ok(output)
    }
}

/// A handler and optional cleanup callback for a single delivery.
///
/// Only context writes and queued actions participate in rollback. Captured
/// local variables live across operations, including failures.
#[non_exhaustive]
pub struct EntityBatch {
    handler: Box<Handler>,
    close: Option<Box<dyn FnOnce() -> Result<()> + Send>>,
}

impl EntityBatch {
    /// Create a batch handler whose result is serialized before each commit.
    #[must_use]
    pub fn new<T: Serialize>(
        mut handler: impl FnMut(&mut EntityContext<'_>) -> Result<Option<T>> + Send + 'static,
    ) -> Self {
        Self {
            handler: Box::new(move |ctx| encode(handler(ctx)?)),
            close: None,
        }
    }

    /// Run cleanup once after all operations, including failed and empty batches.
    #[must_use]
    pub fn with_close(mut self, close: impl FnOnce() -> Result<()> + Send + 'static) -> Self {
        self.close = Some(Box::new(close));
        self
    }
}

/// Entity registrations shared across independent batch executions.
///
/// Exact normalized names take precedence over an explicit `*` fallback.
/// Nothing here subscribes a worker or sends a completion.
#[derive(Default)]
#[non_exhaustive]
pub struct EntityRegistry {
    factories: HashMap<String, Box<Factory>>,
}

impl EntityRegistry {
    /// Register a function that manages state explicitly through [`EntityContext`].
    ///
    /// Return `None` to omit a result or `Some(Value::Null)` for JSON null.
    ///
    /// # Errors
    /// Rejects invalid names or an existing registration under the same normalized name.
    pub fn register<T: Serialize>(
        &mut self,
        name: &str,
        handler: impl Fn(&mut EntityContext<'_>) -> Result<Option<T>> + Send + Sync + 'static,
    ) -> Result<()> {
        self.register_shared(name, move |ctx| encode(handler(ctx)?))
    }

    /// Register a typed dispatcher with automatic state persistence.
    ///
    /// # Errors
    /// Rejects invalid or duplicate entity names.
    pub fn register_typed<S: Default + DeserializeOwned + Serialize + 'static>(
        &mut self,
        name: &str,
        dispatcher: EntityDispatcher<S>,
    ) -> Result<()> {
        self.register_shared(name, move |ctx| dispatcher.dispatch(ctx))
    }

    fn register_shared(
        &mut self,
        name: &str,
        handler: impl Fn(&mut EntityContext<'_>) -> Output + Send + Sync + 'static,
    ) -> Result<()> {
        let handler = Arc::new(handler);
        self.register_factory(name, move |_| {
            let handler = Arc::clone(&handler);
            Ok(EntityBatch {
                handler: Box::new(move |ctx| handler(ctx)),
                close: None,
            })
        })
    }

    /// Create a fresh handler for each batch, even when no state exists.
    ///
    /// # Errors
    /// Rejects invalid or duplicate names without replacing existing registrations.
    pub fn register_factory(
        &mut self,
        name: &str,
        factory: impl Fn(&EntityId) -> Result<EntityBatch> + Send + Sync + 'static,
    ) -> Result<()> {
        let id = EntityId::new(name, "")?;
        let Entry::Vacant(slot) = self.factories.entry(id.name().into()) else {
            bail!("entity {name:?} already registered")
        };
        slot.insert(Box::new(factory));
        Ok(())
    }

    /// Iterate over normalized registration names, including any wildcard.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.factories.keys().map(String::as_str)
    }

    /// Execute a legacy batch in order and prepare its completion.
    ///
    /// # Errors
    /// Invalid IDs and factory or cleanup errors reject the batch. Operation
    /// errors and unwinding handler panics produce individual failure results.
    pub fn execute(
        &self,
        request: EntityBatchRequest,
        completion_token: String,
    ) -> Result<EntityBatchResult> {
        self.execute_batch(request, Vec::new(), completion_token)
    }

    /// Execute a DTS request and retain one routing record per operation.
    ///
    /// # Errors
    /// Propagates [`EntityRequest::into_batch`] and [`Self::execute`] errors.
    pub fn execute_v2(
        &self,
        request: EntityRequest,
        completion_token: String,
    ) -> Result<EntityBatchResult> {
        let (batch, infos) = request.into_batch()?;
        self.execute_batch(batch, infos, completion_token)
    }

    pub(crate) fn execute_batch(
        &self,
        request: EntityBatchRequest,
        operation_infos: Vec<OperationInfo>,
        completion_token: String,
    ) -> Result<EntityBatchResult> {
        self.execute_batch_traced(request, operation_infos, completion_token, None)
    }

    pub(crate) fn execute_batch_traced(
        &self,
        request: EntityBatchRequest,
        operation_infos: Vec<OperationInfo>,
        completion_token: String,
        delivery: Option<&crate::delivery_tracing::EntityDelivery>,
    ) -> Result<EntityBatchResult> {
        self.execute_with_codec(request, operation_infos, completion_token, delivery, None)
    }

    pub(crate) fn execute_with_codec(
        &self,
        request: EntityBatchRequest,
        operation_infos: Vec<OperationInfo>,
        completion_token: String,
        delivery: Option<&crate::delivery_tracing::EntityDelivery>,
        codec: Option<StartCodec<'_>>,
    ) -> Result<EntityBatchResult> {
        let id = request
            .instance_id
            .parse::<EntityId>()
            .context("invalid entity instance ID")?;
        let mut result = EntityBatchResult {
            entity_state: request.entity_state,
            completion_token,
            operation_infos,
            results: Vec::with_capacity(request.operations.len()),
            ..Default::default()
        };
        let Some(factory) = self
            .factories
            .get(id.name())
            .or_else(|| self.factories.get("*"))
        else {
            for _ in request.operations {
                let details = TaskFailureDetails {
                    error_type: "EntityTaskNotFound".into(),
                    error_message: format!("No entity task named '{}' was found.", id.name()),
                    is_non_retriable: true,
                    ..Default::default()
                };
                result
                    .results
                    .push(failed(details, SystemTime::now().into()));
            }
            return Ok(result);
        };
        // Keep the wire checkpoint intact until a replacement is encodable.
        let mut state = Checkpoint {
            wire: result.entity_state.take(),
            ..Default::default()
        };
        let mut batch =
            factory(&id).with_context(|| format!("failed to create entity {:?}", id.name()))?;
        for (index, operation) in request.operations.into_iter().enumerate() {
            // V2 routing is positional. Legacy batches carry the signal flag by request ID.
            let signal = match result.operation_infos.get(index) {
                Some(info) => info.response_destination.is_none(),
                None => matches!(
                    request
                        .properties
                        .get(&signal_property(&operation.request_id))
                        .and_then(|value| value.kind.as_ref()),
                    Some(Kind::BoolValue(true))
                ),
            };
            let checkpoint = result.actions.len();
            let context = delivery.and_then(|trace| trace.context(index, &operation.request_id));
            let run = || {
                invoke(
                    &mut batch,
                    &id,
                    operation,
                    signal,
                    &mut state,
                    &mut result.actions,
                    StartInput(codec),
                )
            };
            let outcome = if let Some(context) = context {
                let outcome = context.scope(run);
                for action in &mut result.actions[checkpoint..] {
                    match &mut action.operation_action_type {
                        Some(Action::SendSignal(signal)) => {
                            signal.parent_trace_context = Some(context.into())
                        }
                        Some(Action::StartNewOrchestration(start)) => {
                            start.parent_trace_context = Some(context.into())
                        }
                        None => {}
                    }
                }
                outcome
            } else {
                run()
            };
            result.results.push(outcome);
        }
        result.entity_state = state.wire;
        if let Some(close) = batch.close {
            close().with_context(|| format!("failed to close entity batch {:?}", id.name()))?;
        }
        Ok(result)
    }
}

fn decode_input(codec: StartCodec<'_>, payload: &mut Option<String>) -> Result<()> {
    if let Some(raw) = payload.as_deref() {
        *payload = codec
            .deserialize(Some(raw))?
            .into_typed()?
            .map(|value| value.to_string());
    }
    Ok(())
}

#[derive(Debug, Default)]
struct Checkpoint {
    wire: Option<String>,
    json: OnceLock<Result<Option<String>, ()>>,
}

impl Checkpoint {
    // Decode only for readers. Remember a failure until a write replaces the
    // checkpoint so unrelated operations can still repair or remove the state.
    fn read(&self, codec: Option<StartCodec<'_>>) -> Result<Option<&str>> {
        let Some(codec) = codec else {
            return Ok(self.wire.as_deref());
        };
        let decoded = self.json.get_or_init(|| {
            let mut value = self.wire.clone();
            convert_operation(|| decode_input(codec, &mut value)).map_err(|_| ())?;
            Ok(value)
        });
        Ok(decoded
            .as_ref()
            .map_err(|()| conversion_failure())?
            .as_deref())
    }
}

fn conversion_failure() -> OperationFailure {
    OperationFailure(TaskFailureDetails {
        error_type: "EntityConversionFailure".into(),
        error_message: "Cannot convert the entity operation payload.".into(),
        is_non_retriable: true,
        ..Default::default()
    })
}

// Converter diagnostics may contain raw payloads. Keep them off the wire.
pub(crate) fn convert_operation<T>(convert: impl FnOnce() -> Result<T>) -> Result<T> {
    match catch_unwind(AssertUnwindSafe(convert)) {
        Ok(Ok(value)) => Ok(value),
        _ => Err(conversion_failure().into()),
    }
}

fn invoke(
    batch: &mut EntityBatch,
    id: &EntityId,
    mut request: OperationRequest,
    signal: bool,
    state: &mut Checkpoint,
    actions: &mut Vec<OperationAction>,
    start_input: StartInput<'_>,
) -> OperationResult {
    use crate::task_registry::encode_result;
    let checkpoint = actions.len();
    let started = SystemTime::now().into();
    let run = || -> Result<_> {
        if let Some(codec) = start_input.0 {
            convert_operation(|| decode_input(codec, &mut request.input))?;
        }
        let mut ctx = EntityContext {
            id,
            request: &request,
            signal,
            started,
            committed: state,
            write: Write::Unchanged,
            actions,
            start_input,
        };
        let mut result = (batch.handler)(&mut ctx)?;
        let mut wire = None;
        if let Some(codec) = start_input.0 {
            convert_operation(|| encode_result(codec, &mut result))?;
            for action in &mut ctx.actions[checkpoint..] {
                if let Some(Action::SendSignal(signal)) = &mut action.operation_action_type {
                    convert_operation(|| encode_result(codec, &mut signal.input))?;
                }
            }
            if let Write::Replace(raw) = &ctx.write {
                wire = Some(raw.clone());
                convert_operation(|| encode_result(codec, &mut wire))?;
            }
        }
        Ok((result, ctx.write, wire))
    };
    let details = match catch_unwind(AssertUnwindSafe(run)) {
        Ok(Ok((result, write, wire))) => {
            match write {
                Write::Unchanged => {}
                Write::Replace(raw) => {
                    *state = if start_input.0.is_some() {
                        Checkpoint {
                            wire,
                            json: OnceLock::from(Ok(Some(raw))),
                        }
                    } else {
                        Checkpoint {
                            wire: Some(raw),
                            ..Default::default()
                        }
                    };
                }
                Write::Delete => *state = Checkpoint::default(),
            }
            return OperationResult {
                result_type: Some(Outcome::Success(OperationResultSuccess {
                    result,
                    start_time_utc: Some(started),
                    end_time_utc: Some(SystemTime::now().into()),
                })),
            };
        }
        Ok(Err(error)) => match error.downcast::<OperationFailure>() {
            Ok(failure) => failure.0,
            Err(other) => crate::failure_properties::from_error(&other, |_| Default::default()),
        },
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("non-string panic");
            TaskFailureDetails {
                error_type: "EntityOperationPanic".into(),
                error_message: format!("entity operation panic: {message}"),
                ..Default::default()
            }
        }
    };
    actions.truncate(checkpoint);
    failed(details, started)
}

fn failed(details: TaskFailureDetails, started: Timestamp) -> OperationResult {
    OperationResult {
        result_type: Some(Outcome::Failure(OperationResultFailure {
            failure_details: Some(details),
            start_time_utc: Some(started),
            end_time_utc: Some(SystemTime::now().into()),
        })),
    }
}

/// A system entity can return a protocol-specific failure to a typed client.
#[derive(Debug)]
pub(crate) struct OperationFailure(pub(crate) TaskFailureDetails);

impl std::fmt::Display for OperationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.error_message)
    }
}

impl std::error::Error for OperationFailure {}
