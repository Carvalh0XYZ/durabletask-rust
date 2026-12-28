//! JSON conversion for Python Durable Task payloads, adapted from durabletask/serialization.py.
//!
//! Select the destination type with Serde. Use ordered maps or records for replay.
//! Use [`CanonicalSet`] for set fields and ordinary vectors for recorded lists.
//! Python nonfinite numbers and unpaired UTF-16 surrogates are outside this JSON subset.
//!
//! # Examples
//!
//! ```
//! use durabletask::python_codec::{DataConverter, Decoded, DEFAULT_DATA_CONVERTER};
//! use durabletask::wire::CreateInstanceRequest;
//!
//! let mut request = CreateInstanceRequest::default();
//! request.input = DEFAULT_DATA_CONVERTER.serialize(Some(&vec![2, 1, 2]))?;
//! let decoded: Decoded<Vec<i32>> = DEFAULT_DATA_CONVERTER.deserialize(request.input.as_deref())?;
//! assert_eq!(decoded.into_typed()?, Some(vec![2, 1, 2]));
//! # Ok::<(), anyhow::Error>(())
//! ```

use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::Error as _};
use serde_json::{Value, ser::Formatter};
use std::{
    any::type_name,
    collections::BTreeSet,
    io::{self, Write},
};

/// Converter for a caller-selected payload type. Implement this for custom wire formats.
pub trait DataConverter<T> {
    /// Encode an optional payload for a protobuf string wrapper.
    ///
    /// # Errors
    /// Returns an error if the value cannot be encoded.
    fn serialize(&self, value: Option<&T>) -> Result<Option<String>>;

    /// Decode the string wrapper and attempt typed reconstruction.
    ///
    /// # Errors
    /// Returns an error for invalid input. Valid JSON with a different shape
    /// can be recovered through [Decoded::Raw].
    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<T>>;

    /// Convert an already parsed value without another JSON text round trip.
    ///
    /// # Errors
    /// A validating converter may reject a value that cannot be reconstructed.
    fn coerce(&self, value: Value) -> Result<Decoded<T>>;
}

/// Result of converting an optional payload.
#[derive(Debug)]
#[must_use]
#[non_exhaustive]
pub enum Decoded<T> {
    /// An absent or empty payload, or a JSON null.
    Absent,
    /// A value reconstructed as the caller's requested type.
    Typed(T),
    /// A valid JSON value which the requested type could not represent.
    Raw {
        /// The parsed value retained for best-effort callers.
        value: Value,
        /// The conversion failure, available to callers for diagnostics.
        error: anyhow::Error,
    },
}

impl<T> Decoded<T> {
    /// Require the requested type for every present payload.
    ///
    /// # Errors
    /// Returns the conversion error retained in [Self::Raw].
    pub fn into_typed(self) -> Result<Option<T>> {
        match self {
            Self::Absent => Ok(None),
            Self::Typed(value) => Ok(Some(value)),
            Self::Raw { error, .. } => Err(error),
        }
    }
}

/// JSON converter for Serde records, primitives, containers and custom representations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JsonDataConverter;

/// Stateless default JSON converter. No type information is loaded from the payload.
pub const DEFAULT_DATA_CONVERTER: JsonDataConverter = JsonDataConverter;

impl<T: Serialize + DeserializeOwned> DataConverter<T> for JsonDataConverter {
    fn serialize(&self, value: Option<&T>) -> Result<Option<String>> {
        value.map(to_json).transpose()
    }

    fn deserialize(&self, data: Option<&str>) -> Result<Decoded<T>> {
        let Some(text) = data.filter(|text| !text.is_empty()) else {
            return Ok(Decoded::Absent);
        };
        self.coerce(parse(text)?)
    }

    fn coerce(&self, value: Value) -> Result<Decoded<T>> {
        if value.is_null() {
            return Ok(Decoded::Absent);
        }
        // Borrow the tree during reconstruction so a failed attempt retains the whole input.
        Ok(match T::deserialize(&value) {
            Ok(typed) => Decoded::Typed(typed),
            Err(error) => Decoded::Raw {
                value,
                error: error.into(),
            },
        })
    }
}

/// Encode one JSON value with Python's default separators and ASCII escapes.
/// Struct fields and ordinary map entries keep their serializer's iteration order.
///
/// # Errors
/// Returns the top-level Rust type and the original Serde error on encoding failure.
pub fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let mut out = Vec::new();
    value
        .serialize(&mut serde_json::Serializer::with_formatter(
            &mut out,
            PythonFormat,
        ))
        .with_context(|| format!("could not serialize {} to JSON", type_name::<T>()))?;
    Ok(String::from_utf8(out)?)
}

/// Strictly decode JSON into a caller-selected type. Use [Value] for untyped data.
///
/// # Errors
/// Rejects malformed JSON and incompatible types. A JSON null returns None.
pub fn from_json<T: DeserializeOwned>(text: &str) -> Result<Option<T>> {
    let value = parse(text)?;
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(serde_json::from_value(value)?))
}

fn parse(text: &str) -> Result<Value> {
    let mut value = serde_json::from_str(text)?;
    strip_markers(&mut value);
    Ok(value)
}

fn strip_markers(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("__durabletask_autoobject__");
            map.values_mut().for_each(strip_markers);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_markers),
        _ => {}
    }
}

/// Opt-in set field. Decoding deduplicates values. Encoding orders elements
/// by their canonical JSON text, so 10 precedes 2. Ordinary vectors preserve
/// the recorded order and all duplicates.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(transparent)]
pub struct CanonicalSet<T: Ord>(pub BTreeSet<T>);

impl<T: Ord + Serialize> Serialize for CanonicalSet<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        canonical_set(&self.0)
            .map_err(S::Error::custom)?
            .serialize(serializer)
    }
}

/// Normalize a collection of distinct set members into a JSON array.
/// Distinct elements with identical JSON representations stay distinct.
/// This also supports application sets whose members do not implement Ord.
///
/// # Errors
/// Propagates failures in custom encoders and JSON key conversion.
pub fn canonical_set<T: Serialize>(members: impl IntoIterator<Item = T>) -> Result<Value> {
    canonical_set_with_keys(members, to_json)
}

/// Normalize set members for an encoder with its own deterministic wire keys.
/// The encoder receives each normalized member once for non-singleton sets.
/// Keys are ordering data only and never replace the output values. Use
/// [canonical_set] for the standard Python wire representation.
///
/// # Errors
/// Propagates member serialization and sort-key encoding failures.
pub fn canonical_set_with_keys<T: Serialize>(
    members: impl IntoIterator<Item = T>,
    mut encode_key: impl FnMut(&Value) -> Result<String>,
) -> Result<Value> {
    let mut values = members
        .into_iter()
        .map(|member| {
            let mut normalized = serde_json::to_value(member)?;
            normalized.sort_all_objects();
            Ok(normalized)
        })
        .collect::<serde_json::Result<Vec<_>>>()
        .context("cannot deterministically serialize set")?;
    if values.len() > 1 {
        // Generate each key from the normalized tree, never from user hooks a second time.
        let mut keyed = values
            .into_iter()
            .map(|value| Ok((encode_key(&value)?, value)))
            .collect::<Result<Vec<_>>>()?;
        keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        values = keyed.into_iter().map(|(_, value)| value).collect();
    }
    Ok(Value::Array(values))
}

struct PythonFormat;

impl Formatter for PythonFormat {
    fn begin_array_value<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        if !first {
            writer.write_all(b", ")?;
        }
        Ok(())
    }

    fn begin_object_key<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.begin_array_value(writer, first)
    }

    fn begin_object_value<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        writer.write_all(b": ")
    }

    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        text: &str,
    ) -> io::Result<()> {
        // Serde has already separated JSON controls, quotes and backslashes.
        let mut start = 0;
        for (index, ch) in text.char_indices() {
            if ch < '\u{7f}' {
                continue;
            }
            writer.write_all(&text.as_bytes()[start..index])?;
            for unit in ch.encode_utf16(&mut [0; 2]) {
                write!(writer, "\\u{unit:04x}")?;
            }
            start = index + ch.len_utf8();
        }
        writer.write_all(&text.as_bytes()[start..])
    }
}
