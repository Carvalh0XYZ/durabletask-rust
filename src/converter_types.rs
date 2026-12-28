//! Type-directed inbound conversion for Python-compatible handler payloads.
//!
//! Implement [Payload] on a Serde record to allow reconstruction. Rust supplies
//! the signature at registration. The active [Converter] decides at each call
//! whether to rebuild the input or deliver the recorded JSON unchanged.
//! Use [CanonicalSet] for mutable sets and [FrozenSet] for immutable members.
//! Both require explicit opt-in. A record containing policy-sensitive fields
//! can delegate those fields to [Converter::coerce] in [Payload::reconstruct].

use crate::{
    entity_dispatch::EntityContext,
    python_codec::{CanonicalSet, from_json, to_json},
    wire::ActivityRequest,
};
use anyhow::{Context as _, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    any::{TypeId, type_name},
    collections::BTreeMap,
    marker::PhantomData,
};

/// A decoded handler input. Raw values include unknown types and failed conversions.
#[derive(Debug, Serialize)]
#[serde(untagged)]
#[must_use]
pub enum Inbound<T> {
    /// Reconstructed using the active converter.
    Typed(T),
    /// Unmodified parsed input. Missing wrappers are represented by JSON null.
    Raw(Value),
}

// Serde alone has no active policy. Preserve the field until the enclosing
// record explicitly applies its converter, even for a perfectly matching array.
impl<'de, T> Deserialize<'de> for Inbound<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        Value::deserialize(input).map(Self::Raw)
    }
}

impl<T> Inbound<T> {
    /// Require a typed argument.
    ///
    /// # Errors
    /// Returns an error for a raw argument.
    pub fn typed(self) -> Result<T> {
        match self {
            Self::Typed(value) => Ok(value),
            Self::Raw(_) => bail!("expected a reconstructed {}", type_name::<T>()),
        }
    }

    /// Require an unconverted argument.
    ///
    /// # Errors
    /// Returns an error for a typed argument.
    pub fn raw(self) -> Result<Value> {
        match self {
            Self::Raw(value) => Ok(value),
            Self::Typed(_) => bail!("expected raw JSON"),
        }
    }
}

/// Registration metadata and reconstruction hook for a handler argument or result.
pub trait Payload: Serialize + DeserializeOwned + 'static {
    /// Whether this type is eligible inside a Python set or immutable tuple member.
    const SET_ELEMENT: bool = true;

    /// Default discovery rule, evaluated after any converter override.
    fn discover(_: &Converter<'_>) -> bool {
        true
    }

    /// Restore a present payload. Override to pass the converter to child fields.
    ///
    /// # Errors
    /// Return a conversion error to preserve the entire original value.
    fn reconstruct(raw: &Value, _: &Converter<'_>) -> Result<Self> {
        Ok(Self::deserialize(raw)?)
    }
}

/// Per-call conversion settings. No converter decisions are stored on handlers.
#[derive(Default, Clone, Copy)]
#[must_use]
pub struct Converter<'a> {
    sets: bool,
    policy: Option<&'a dyn Fn(TypeId) -> Option<bool>>,
    diagnostic: Option<&'a dyn Fn(&str)>,
}

impl<'a> Converter<'a> {
    /// Enable typed set arguments. The default preserves historical arrays.
    pub fn enable_generic_sets(mut self) -> Self {
        self.sets = true;
        self
    }

    /// Compatibility spelling of [Self::enable_generic_sets].
    pub fn enable_set_coercion(self) -> Self {
        self.enable_generic_sets()
    }

    /// Override specific type decisions. Return None for the default behavior.
    pub fn with_policy(mut self, policy: &'a dyn Fn(TypeId) -> Option<bool>) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Supply a debug logger for best-effort conversion failures.
    pub fn with_diagnostics(mut self, log: &'a dyn Fn(&str)) -> Self {
        self.diagnostic = Some(log);
        self
    }

    /// Evaluate the active policy, including overrides for nested type arguments.
    #[must_use]
    pub fn can_reconstruct<T: Payload>(&self) -> bool {
        let id = TypeId::of::<T>();
        if id == TypeId::of::<Value>() || id == TypeId::of::<()>() {
            return false;
        }
        self.policy
            .and_then(|policy| policy(id))
            .unwrap_or_else(|| T::discover(self))
    }

    /// Preserve raw values on a declined or unsuccessful reconstruction.
    pub fn coerce<T: Payload>(&self, value: Value) -> Inbound<T> {
        if !value.is_null() && self.can_reconstruct::<T>() {
            match T::reconstruct(&value, self) {
                Ok(typed) => return Inbound::Typed(typed),
                Err(error) => {
                    if let Some(log) = self.diagnostic {
                        log(&format!(
                            "could not coerce payload to {}: {error}",
                            type_name::<T>()
                        ));
                    }
                }
            }
        }
        Inbound::Raw(value)
    }

    /// Decode a Python JSON wrapper, including the SDK's legacy object markers.
    ///
    /// # Errors
    /// Returns an error on malformed JSON, before the handler runs.
    pub fn deserialize<T: Payload>(&self, input: Option<&str>) -> Result<Inbound<T>> {
        let value = match input {
            None | Some("") => Value::Null,
            Some(text) => from_json::<Value>(text)?.unwrap_or(Value::Null),
        };
        Ok(self.coerce(value))
    }

    /// Apply the same inbound policy inside an entity operation.
    ///
    /// # Errors
    /// Returns an error for malformed operation input.
    pub fn entity_input<T: Payload>(&self, ctx: &EntityContext<'_>) -> Result<Inbound<T>> {
        Ok(self.coerce(ctx.optional_input()?.unwrap_or(Value::Null)))
    }
}

macro_rules! native {
    ($($ty:ty),+ $(,)?) => {$(
        impl Payload for $ty {
            fn discover(_: &Converter<'_>) -> bool { false }
        }
    )+};
}
native!(
    (),
    bool,
    i8,
    i16,
    i32,
    i64,
    isize,
    u8,
    u16,
    u32,
    u64,
    usize,
    f32,
    f64,
    String,
    Value
);

impl<T: Payload> Payload for Option<T> {
    const SET_ELEMENT: bool = T::SET_ELEMENT;
    fn discover(c: &Converter<'_>) -> bool {
        c.can_reconstruct::<T>()
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        if raw.is_null() {
            Ok(None)
        } else {
            T::reconstruct(raw, c).map(Some)
        }
    }
}

fn members<T: Payload, C: FromIterator<T>>(raw: &Value, c: &Converter<'_>) -> Result<C> {
    raw.as_array()
        .context("expected an array")?
        .iter()
        .map(|item| T::reconstruct(item, c))
        .collect()
}

impl<T: Payload> Payload for Vec<T> {
    const SET_ELEMENT: bool = false;
    fn discover(c: &Converter<'_>) -> bool {
        c.can_reconstruct::<T>()
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        members::<T, _>(raw, c)
    }
}

impl<T: Payload> Payload for BTreeMap<String, T> {
    const SET_ELEMENT: bool = false;
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
}

impl<A: Payload, B: Payload> Payload for (A, B) {
    const SET_ELEMENT: bool = A::SET_ELEMENT && B::SET_ELEMENT;
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        let [first, second] = raw.as_array().context("expected a pair")?.as_slice() else {
            bail!("expected exactly two tuple members")
        };
        Ok((A::reconstruct(first, c)?, B::reconstruct(second, c)?))
    }
}

impl<T: Payload> Payload for Box<[T]> {
    const SET_ELEMENT: bool = T::SET_ELEMENT;
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        members::<T, _>(raw, c)
    }
}

impl<T: Payload, const N: usize> Payload for [T; N]
where
    [T; N]: Serialize + DeserializeOwned,
{
    const SET_ELEMENT: bool = T::SET_ELEMENT;
    fn discover(_: &Converter<'_>) -> bool {
        false
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        members::<T, Vec<_>>(raw, c)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("expected {N} tuple members"))
    }
}

impl<T: Payload + Ord> Payload for CanonicalSet<T> {
    const SET_ELEMENT: bool = false;
    fn discover(c: &Converter<'_>) -> bool {
        c.sets && T::SET_ELEMENT
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        Ok(Self(members::<T, _>(raw, c)?))
    }
}

/// Immutable set with the SDK's canonical JSON order. Can itself be a set member.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FrozenSet<T: Ord>(CanonicalSet<T>);

impl<T: Ord> From<CanonicalSet<T>> for FrozenSet<T> {
    fn from(values: CanonicalSet<T>) -> Self {
        Self(values)
    }
}

impl<T: Ord, const N: usize> From<[T; N]> for FrozenSet<T> {
    fn from(values: [T; N]) -> Self {
        Self(CanonicalSet(values.into()))
    }
}

impl<T: Ord> FrozenSet<T> {
    /// Borrow the members in Rust order. Wire order is determined separately.
    pub fn iter(&self) -> std::collections::btree_set::Iter<'_, T> {
        self.0.0.iter()
    }
}

impl<'a, T: Ord> IntoIterator for &'a FrozenSet<T> {
    type Item = &'a T;
    type IntoIter = std::collections::btree_set::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Payload + Ord> Payload for FrozenSet<T> {
    const SET_ELEMENT: bool = T::SET_ELEMENT;
    fn discover(c: &Converter<'_>) -> bool {
        c.sets && T::SET_ELEMENT
    }
    fn reconstruct(raw: &Value, c: &Converter<'_>) -> Result<Self> {
        CanonicalSet::<T>::reconstruct(raw, c).map(Self)
    }
}

/// A handler with compiler-resolved input and result types.
#[must_use]
pub struct Handler<I, O, F> {
    call: F,
    signature: PhantomData<fn(I) -> O>,
}

/// Bind a handler without executing it or caching a converter's decision.
pub fn handler<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O>>(
    call: F,
) -> Handler<I, O, F> {
    Handler {
        call,
        signature: PhantomData,
    }
}

impl<I: Payload, O: Payload, F: Fn(Inbound<I>) -> Result<O>> Handler<I, O, F> {
    /// Shared discovery for activity and orchestration input.
    #[must_use]
    pub fn input_type(&self, c: &Converter<'_>) -> Option<TypeId> {
        c.can_reconstruct::<I>().then(TypeId::of::<I>)
    }

    /// Return the output type only when the converter can restore it.
    #[must_use]
    pub fn output_type(&self, c: &Converter<'_>) -> Option<TypeId> {
        c.can_reconstruct::<O>().then(TypeId::of::<O>)
    }

    /// Invoke a handler on an already parsed orchestration input.
    ///
    /// # Errors
    /// Propagates the handler's error.
    pub fn invoke(&self, c: &Converter<'_>, input: Value) -> Result<O> {
        (self.call)(c.coerce(input))
    }

    /// Decode an activity request and return a serialized result wrapper.
    ///
    /// # Errors
    /// Returns input syntax, handler or output encoding errors.
    pub fn execute(&self, c: &Converter<'_>, request: &ActivityRequest) -> Result<Option<String>> {
        let output = (self.call)(c.deserialize(request.input.as_deref())?)?;
        let wire = to_json(&output)?;
        Ok((wire != "null").then_some(wire))
    }
}
