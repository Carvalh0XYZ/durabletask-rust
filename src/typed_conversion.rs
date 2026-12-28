//! Typed reconstruction for stored records with custom initializers.
//!
//! Supply the initializer's parameter metadata from the application schema.
//! Only declared fields are forwarded. Normal fields are always eligible,
//! while derived or persisted fields must be accepted as keyword arguments.
//! A shared [Initializer] resolves its signature only when a persisted field
//! occurs. [RecordCodec] implements the SDK's [DataConverter] interface.
//! At an entity write boundary, [read_state] propagates conversion failures
//! so an incompatible checkpoint cannot be mistaken for a missing one.

use crate::{
    converter_types::{Converter, Payload},
    entity_dispatch::EntityContext,
    python_codec::{DataConverter, Decoded, from_json, to_json},
};
use anyhow::{Context as _, Result};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use std::{marker::PhantomData, sync::OnceLock};

/// Parameters in declaration order, including the receiver of an instance method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parameter {
    /// Positional or keyword. The first such parameter at position zero
    /// is reserved when the initializer is bound to an instance.
    Named(&'static str),
    /// Accepted only by keyword.
    KeywordOnly(&'static str),
    /// Positional-only names remain available to a keyword capture.
    PositionalOnly(&'static str),
    /// Accept additional declared fields by name.
    Keywords,
}

/// Lazy constructor metadata shared by all records using the same initializer.
/// A missing signature preserves the declared legacy fields.
pub struct Initializer<'a> {
    load: Box<dyn Fn() -> Option<Vec<Parameter>> + Send + Sync + 'a>,
    parameters: OnceLock<Option<Vec<Parameter>>>,
    bound: bool,
}

impl<'a> Initializer<'a> {
    /// Describe an instance initializer. Return None when metadata is unavailable.
    pub fn new(load: impl Fn() -> Option<Vec<Parameter>> + Send + Sync + 'a) -> Self {
        Self {
            load: Box::new(load),
            parameters: OnceLock::new(),
            bound: true,
        }
    }

    /// Use a factory whose exposed signature has no implicit receiver.
    #[must_use]
    pub fn without_receiver(mut self) -> Self {
        self.bound = false;
        self
    }

    fn accepts(&self, name: &str) -> bool {
        let Some(params) = self.parameters.get_or_init(&self.load) else {
            return true;
        };
        if self.bound
            && matches!(params.first(), Some(Parameter::Named(receiver)) if *receiver == name)
        {
            return false;
        }
        params.iter().any(|p| match p {
            Parameter::Named(key) | Parameter::KeywordOnly(key) => *key == name,
            Parameter::Keywords => true,
            Parameter::PositionalOnly(_) => false,
        })
    }
}

/// The eligible constructor arguments and the active nested conversion policy.
pub struct Fields<'a> {
    input: &'a Map<String, Value>,
    ordinary: &'a [&'a str],
    persisted: &'a [&'a str],
    initializer: &'a Initializer<'a>,
    converter: Converter<'a>,
}

impl Fields<'_> {
    fn get(&self, key: &str) -> Option<&Value> {
        let value = self.input.get(key)?;
        (self.ordinary.contains(&key)
            || (self.persisted.contains(&key) && self.initializer.accepts(key)))
        .then_some(value)
    }

    /// Distinguish an explicit null from an omitted argument.
    #[must_use]
    pub fn contains(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Decode a field, returning None only for omitted arguments.
    ///
    /// # Errors
    /// Returns a decoding error for incompatible present values.
    pub fn optional<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        self.get(key)
            .map(T::deserialize)
            .transpose()
            .with_context(|| format!("invalid field {key}"))
    }

    /// Require a field with its declared Serde representation.
    ///
    /// # Errors
    /// Rejects missing or incompatible arguments.
    pub fn read<T: DeserializeOwned>(&self, key: &str) -> Result<T> {
        self.optional(key)?
            .with_context(|| format!("missing field {key}"))
    }

    /// Reconstruct a required field using the active converter and nested hooks.
    ///
    /// # Errors
    /// Rejects missing, declined or incompatible fields.
    pub fn typed<T: Payload>(&self, key: &str) -> Result<T> {
        let raw = self
            .get(key)
            .with_context(|| format!("missing field {key}"))?;
        self.converter
            .coerce(raw.clone())
            .typed()
            .with_context(|| format!("invalid field {key}"))
    }
}

/// Best-effort JSON codec for records with an application-supplied constructor.
pub struct RecordCodec<'a, T, F> {
    initializer: &'a Initializer<'a>,
    ordinary: &'a [&'a str],
    persisted: &'a [&'a str],
    construct: F,
    converter: Converter<'a>,
    record: PhantomData<fn() -> T>,
}

impl<'a, T, F: Fn(Fields<'_>) -> Result<T>> RecordCodec<'a, T, F> {
    /// Declare normal and non-init fields separately. Unknown keys are never forwarded.
    pub fn new(
        initializer: &'a Initializer<'a>,
        ordinary: &'a [&'a str],
        persisted: &'a [&'a str],
        construct: F,
    ) -> Self {
        Self {
            initializer,
            ordinary,
            persisted,
            construct,
            converter: Converter::default(),
            record: PhantomData,
        }
    }

    /// Select the policy for [Fields::typed] on every constructor call.
    #[must_use]
    pub fn with_converter(mut self, converter: Converter<'a>) -> Self {
        self.converter = converter;
        self
    }
}

impl<T: Serialize, F: Fn(Fields<'_>) -> Result<T>> DataConverter<T> for RecordCodec<'_, T, F> {
    fn serialize(&self, value: Option<&T>) -> Result<Option<String>> {
        value.map(to_json).transpose()
    }

    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<T>> {
        let Some(data) = data.filter(|s| !s.is_empty()) else {
            return Ok(Decoded::Absent);
        };
        match from_json::<Value>(data)? {
            Some(value) => self.coerce(value),
            None => Ok(Decoded::Absent),
        }
    }

    fn coerce(&self, value: Value) -> Result<Decoded<T>> {
        if value.is_null() {
            return Ok(Decoded::Absent);
        }
        let restored = value
            .as_object()
            .context("expected a record")
            .and_then(|input| {
                (self.construct)(Fields {
                    input,
                    ordinary: self.ordinary,
                    persisted: self.persisted,
                    initializer: self.initializer,
                    converter: self.converter,
                })
            });
        Ok(match restored {
            Ok(record) => Decoded::Typed(record),
            Err(error) => Decoded::Raw { value, error },
        })
    }
}

/// Read the current entity checkpoint through an SDK data converter.
///
/// # Errors
/// Propagates decoding failures, including best-effort fallback.
pub fn read_state<T>(ctx: &EntityContext<'_>, codec: &impl DataConverter<T>) -> Result<Option<T>> {
    codec.deserialize(ctx.checked_state()?)?.into_typed()
}

/// Stage a checkpoint only after a successful, nonempty encoding.
///
/// # Errors
/// Rejects serialization errors and absent or empty encodings to prevent accidental deletion.
pub fn write_state<T>(
    ctx: &mut EntityContext<'_>,
    codec: &impl DataConverter<T>,
    value: &T,
) -> Result<()> {
    let encoded = codec
        .serialize(Some(value))?
        .filter(|s| !s.is_empty())
        .context("empty entity checkpoint")?;
    ctx.set_raw_state(encoded);
    Ok(())
}

use crate::{
    history_serialization::{HistoryFailure, IsoTime},
    wire::{HistoryEvent, TaskFailureDetails, history_event::EventType as Event},
};
use chrono::{NaiveDateTime, Timelike};
use prost_types::Timestamp;
use serde::{
    Serializer,
    ser::{Error as _, SerializeMap},
};
use std::collections::BTreeSet;

fn wall_time(time: NaiveDateTime) -> String {
    let pattern = if time.nanosecond() / 1000 == 0 {
        "%Y-%m-%dT%H:%M:%S"
    } else {
        "%Y-%m-%dT%H:%M:%S%.6f"
    };
    time.format(pattern).to_string()
}

/// Python history fields that are not representable by the state protobuf.
/// Object fields retain declaration order, including inside mixed lists.
pub enum HistoryValue<'a> {
    /// Plain JSON data.
    Json(Value),
    /// UTC instant with Python microsecond precision.
    Utc(Timestamp),
    /// A recorded wall time without a timezone.
    Naive(NaiveDateTime),
    /// A failure with its complete cause chain.
    Failure(&'a TaskFailureDetails),
    /// Ordered sequence.
    List(Vec<Self>),
    /// Ordered dictionary. Duplicate names are rejected during serialization.
    Object(Vec<(&'a str, Self)>),
}

fn write_fields<S: Serializer>(
    fields: &[(&str, HistoryValue<'_>)],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut seen = BTreeSet::new();
    let mut map = serializer.serialize_map(Some(fields.len()))?;
    for (key, value) in fields {
        if !seen.insert(*key) {
            return Err(S::Error::custom("duplicate history field"));
        }
        map.serialize_entry(key, value)?;
    }
    map.end()
}

impl Serialize for HistoryValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Json(value) => value.serialize(serializer),
            Self::Utc(time) => IsoTime(*time).serialize(serializer),
            Self::Naive(time) => serializer.serialize_str(&wall_time(*time)),
            Self::Failure(details) => HistoryFailure(details).serialize(serializer),
            Self::List(items) => items.serialize(serializer),
            Self::Object(fields) => write_fields(fields, serializer),
        }
    }
}

/// Project a legacy Python state dictionary into an empty history-state envelope.
/// Serialize the result directly to preserve order or use serde_json::to_value for an owned copy.
///
/// # Errors
/// Rejects other event types and populated protobuf states to avoid overwriting data.
pub fn legacy_state<'a>(
    event: &HistoryEvent,
    fields: &'a [(&'a str, HistoryValue<'a>)],
) -> Result<impl Serialize + use<'a>> {
    #[derive(Serialize)]
    struct State<'a> {
        event_id: i32,
        timestamp: IsoTime,
        #[serde(serialize_with = "write_fields")]
        orchestration_state: &'a [(&'a str, HistoryValue<'a>)],
    }
    anyhow::ensure!(
        matches!(&event.event_type,Some(Event::HistoryState(state)) if state.orchestration_state.is_none()),
        "expected an empty history state envelope"
    );
    Ok(State {
        event_id: event.event_id,
        timestamp: IsoTime(event.timestamp.unwrap_or_default()),
        orchestration_state: fields,
    })
}

/// Attach a recorded Python wall time to a start event without inventing a UTC offset.
/// This affects the projection only. The original protobuf remains unchanged.
///
/// # Errors
/// Rejects other event types and any start that already has a scheduled timestamp.
pub fn legacy_start(event: &HistoryEvent, schedule: NaiveDateTime) -> Result<impl Serialize + '_> {
    struct Start<'a>(&'a HistoryEvent, String);
    impl Serialize for Start<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.serialize_history_fields(serializer, Some(&self.1))
        }
    }
    anyhow::ensure!(
        matches!(&event.event_type,Some(Event::ExecutionStarted(start)) if start.scheduled_start_timestamp.is_none()),
        "expected an execution start without a scheduled timestamp"
    );
    Ok(Start(event, wall_time(schedule)))
}

use crate::{
    converter_types::{Handler, Inbound, handler},
    wire::ActivityRequest,
};
use std::{
    any::{Any, TypeId, type_name},
    collections::HashMap,
};

type BoundCodec<T> = Box<dyn DataConverter<T> + Send + Sync>;

/// Local model names and converters for dynamically selected payloads.
/// Only application code supplies bindings. Payload data never chooses a type.
/// Complete registrations before binding handlers.
#[derive(Default)]
pub struct TypeCatalog {
    names: HashMap<String, TypeId>,
    codecs: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl TypeCatalog {
    /// Associate a wire name with a Serde type. Aliases reuse the existing codec.
    ///
    /// # Errors
    /// Rejects blank names and attempts to replace previously registered names.
    pub fn register<T: Payload>(&mut self, name: &str) -> Result<()> {
        anyhow::ensure!(
            !name.trim().is_empty() && !self.names.contains_key(name),
            "invalid or duplicate type name {name:?}"
        );
        let id = TypeId::of::<T>();
        self.names.insert(name.to_owned(), id);
        self.codecs.entry(id).or_insert_with(|| {
            let codec: BoundCodec<T> = Box::new(crate::python_codec::JsonDataConverter);
            Box::new(codec)
        });
        Ok(())
    }

    /// Bind an application converter by its concrete model type. Models need
    /// no Serde implementation. Use [Self::register] for normal JSON types.
    /// A client and its worker can share the same catalog.
    ///
    /// # Errors
    /// Rejects attempts to replace a previously selected converter.
    pub fn bind<T: Any>(
        &mut self,
        codec: impl DataConverter<T> + Send + Sync + 'static,
    ) -> Result<()> {
        let std::collections::hash_map::Entry::Vacant(slot) = self.codecs.entry(TypeId::of::<T>())
        else {
            anyhow::bail!("converter already bound for {}", type_name::<T>());
        };
        let codec: BoundCodec<T> = Box::new(codec);
        slot.insert(Box::new(codec));
        Ok(())
    }

    /// Select a converter from the application's type, never from input data.
    ///
    /// # Errors
    /// Rejects unregistered types before running a constructor or activity.
    pub fn codec<T: Any>(&self) -> Result<&(dyn DataConverter<T> + Send + Sync)> {
        self.codecs
            .get(&TypeId::of::<T>())
            .and_then(|binding| binding.downcast_ref::<BoundCodec<T>>())
            .map(Box::as_ref)
            .with_context(|| format!("no JSON encoder for {}", type_name::<T>()))
    }

    /// Encode JSON or a registered model without a Serde bound at the call site.
    ///
    /// # Errors
    /// Rejects unregistered objects and absent encodings of present models.
    pub fn encode<T: Any>(&self, value: &T) -> Result<String> {
        if let Some(json) = (value as &dyn Any).downcast_ref::<Value>()
            && !self.codecs.contains_key(&TypeId::of::<T>())
        {
            return to_json(json);
        }
        self.codec::<T>()?
            .serialize(Some(value))?
            .filter(|data| !data.is_empty())
            .context("missing model encoding")
    }

    /// Schedule a Python activity with a required input and result. The input
    /// converter supplies the recorded string. The result converter validates
    /// the JSON value decoded by replay, including previously committed results.
    ///
    /// # Errors
    /// Propagate suspension with `?`. Unknown bindings, conversion errors,
    /// missing results, task failures and inconsistent history fail the call.
    pub fn call<I: Any, O: Any>(
        &self,
        ctx: &mut crate::Context<'_>,
        name: &str,
        input: &I,
    ) -> Result<O> {
        use crate::wire::{
            ScheduleTaskAction, orchestrator_action::OrchestratorActionType as Action,
        };
        let output = self.codec::<O>()?;
        let action = Action::ScheduleTask(ScheduleTaskAction {
            name: name.to_owned(),
            input: Some(self.encode(input)?),
            ..Default::default()
        });
        let value = ctx
            .python_call::<Value>(action, None, None, None)?
            .context("missing activity result")?;
        output
            .coerce(value)?
            .into_typed()?
            .context("absent activity result")
    }

    fn resolves<T: Payload>(&self, name: &str) -> bool {
        self.names.get(name) == Some(&TypeId::of::<T>())
    }

    /// Bind a typed activity to declared input and result names. The returned
    /// registration remembers only name resolution, never a policy decision.
    pub fn activity<I: Payload, O: Payload, F: Fn(I) -> Result<O>>(
        &self,
        input: &str,
        output: &str,
        call: F,
    ) -> NamedActivity<I, O, impl Fn(Inbound<I>) -> Result<O>> {
        NamedActivity {
            input: self.resolves::<I>(input),
            output: self.resolves::<O>(output),
            handler: handler(move |value: Inbound<I>| call(value.typed()?)),
        }
    }
}

/// A typed activity whose declared names must agree with its Rust signature.
#[must_use]
pub struct NamedActivity<I, O, F> {
    input: bool,
    output: bool,
    handler: Handler<I, O, F>,
}

impl<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O>> NamedActivity<I, O, F> {
    /// Resolve the input against the current converter.
    #[must_use]
    pub fn input_type(&self, converter: &Converter<'_>) -> Option<TypeId> {
        if self.input {
            self.handler.input_type(converter)
        } else {
            None
        }
    }

    /// Resolve the return annotation against the current converter.
    #[must_use]
    pub fn output_type(&self, converter: &Converter<'_>) -> Option<TypeId> {
        if self.output {
            self.handler.output_type(converter)
        } else {
            None
        }
    }

    /// Invoke the SDK's typed handler with a recorded activity request.
    ///
    /// # Errors
    /// Rejects mismatched bindings before running application code. A raw input
    /// cannot be passed to a typed callback. Propagates handler and wire errors.
    pub fn execute(
        &self,
        converter: &Converter<'_>,
        request: &ActivityRequest,
    ) -> Result<Option<String>> {
        anyhow::ensure!(self.input && self.output, "unresolved activity signature");
        self.handler.execute(converter, request)
    }
}

impl Fields<'_> {
    /// Resolve declared alternatives before invoking any typed constructor.
    /// Unresolved and ambiguous hints preserve their original parsed JSON.
    ///
    /// # Errors
    /// Rejects a missing or excluded argument.
    pub fn hinted<T: Payload>(
        &self,
        key: &str,
        types: &TypeCatalog,
        alternatives: &[&str],
    ) -> Result<Inbound<T>> {
        let raw = self
            .get(key)
            .with_context(|| format!("missing field {key}"))?
            .clone();
        Ok(match alternatives {
            [name] if types.resolves::<T>(name) => self.converter.coerce(raw),
            _ => Inbound::Raw(raw),
        })
    }
}

/// Replay using the default Python codec and emit successful JSON results in
/// the field order declared by T. Pending work, failures and continue-as-new
/// payloads pass through unchanged. A declared result cannot discard fields.
///
/// # Errors
/// Propagates replay errors and rejects incompatible or lossy result schemas.
pub fn replay_typed<T: Serialize + DeserializeOwned>(
    workflow: &impl crate::Workflow,
    request: crate::wire::OrchestratorRequest,
) -> Result<crate::wire::OrchestratorResponse> {
    use crate::wire::{OrchestrationStatus, orchestrator_action::OrchestratorActionType as Action};
    let mut response = crate::PythonExecutor::default().execute(workflow, request)?;
    for action in &mut response.actions {
        let Some(Action::CompleteOrchestration(end)) = &mut action.orchestrator_action_type else {
            continue;
        };
        if end.orchestration_status != i32::from(OrchestrationStatus::Completed) {
            continue;
        }
        if let Some(wire) = &mut end.result {
            let original: Value = serde_json::from_str(wire)?;
            let typed = T::deserialize(&original)?;
            let ordered = to_json(&typed)?;
            anyhow::ensure!(
                serde_json::from_str::<Value>(&ordered)? == original,
                "declared result changes recorded JSON"
            );
            *wire = ordered;
        }
    }
    Ok(response)
}

/// A protobuf history envelope, optionally supplemented with values that cannot
/// travel through a protobuf timestamp or orchestration state.
pub enum HistoryRecord<'a> {
    /// Use the event as received.
    Wire(&'a HistoryEvent),
    /// A start with a timezone-free scheduled time.
    Scheduled(&'a HistoryEvent, NaiveDateTime),
    /// A state containing application records, timestamps and failures.
    State(&'a HistoryEvent, &'a [(&'a str, HistoryValue<'a>)]),
}

/// Build the Python history dictionary without an export discriminator.
///
/// # Errors
/// Rejects invalid timestamps, duplicate fields and incompatible envelopes.
pub fn history_to_dict(record: HistoryRecord<'_>) -> Result<Value> {
    Ok(match record {
        HistoryRecord::Wire(event) => event.to_dict()?,
        HistoryRecord::Scheduled(event, time) => serde_json::to_value(legacy_start(event, time)?)?,
        HistoryRecord::State(event, fields) => serde_json::to_value(legacy_state(event, fields)?)?,
    })
}
