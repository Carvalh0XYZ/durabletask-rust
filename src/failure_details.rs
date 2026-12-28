//! Failure inspection and optional diagnostics for durable tasks.

use crate::wire::TaskFailureDetails;
use prost_types::{NullValue, Struct, Value as ProtoValue, value::Kind};
use serde_json::Value;
use std::{error::Error, fmt, ptr};

/// An argument validation failure that retains its original cause.
#[derive(Debug)]
pub struct InvalidArgument(anyhow::Error);

impl From<anyhow::Error> for InvalidArgument {
    fn from(cause: anyhow::Error) -> Self {
        Self(cause)
    }
}

impl fmt::Display for InvalidArgument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid argument: {}", self.0)
    }
}

impl Error for InvalidArgument {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.0.as_ref())
    }
}

impl fmt::Display for TaskFailureDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.error_type.is_empty() {
            write!(f, "{}: ", self.error_type)?;
        }
        f.write_str(&self.error_message)
    }
}

impl TaskFailureDetails {
    /// Search the entire cause chain for any exact wire type, as in Go.
    #[must_use]
    pub fn is_caused_by(&self, error_types: &[&str]) -> bool {
        std::iter::successors(Some(self), |frame| frame.inner_failure.as_deref())
            .any(|frame| error_types.contains(&frame.error_type.as_str()))
    }

    /// Match a Python error name on this frame only.
    ///
    /// A bare name matches the last segment of a qualified name on either side.
    /// Use [`Self::is_caused_by`] to inspect inner failures.
    ///
    /// # Examples
    ///
    /// ```
    /// use durabletask::wire::TaskFailureDetails;
    /// let failure = TaskFailureDetails {
    ///     error_type: "builtins.ValueError".into(),
    ///     ..Default::default()
    /// };
    /// assert!(failure.is_error_type("ValueError"));
    /// assert!(!failure.is_error_type("another.ValueError"));
    /// ```
    #[must_use]
    pub fn is_error_type(&self, name: &str) -> bool {
        let stored = self.error_type.as_str();
        if stored.is_empty() || name.is_empty() {
            return false;
        }
        if stored.contains('.') && name.contains('.') {
            return stored == name;
        }
        stored.rsplit('.').next() == name.rsplit('.').next()
    }

    /// Capture a Rust error chain with optional JSON properties for each cause.
    ///
    /// The provider returns an object or null. Provider errors and invalid
    /// output produce a warning and leave the affected frame without properties.
    /// Like the Python SDK, capture the outer frame and up to ten inner causes.
    #[must_use]
    pub fn from_error_with_properties(
        error: &anyhow::Error,
        mut provider: impl FnMut(&(dyn Error + 'static)) -> anyhow::Result<Value>,
        mut warn: impl FnMut(&str),
    ) -> Self {
        const MAX_FRAMES: usize = 11;
        const INVALID: &str =
            "ExceptionPropertiesProvider returned invalid properties for RustError.";
        let mut seen: Vec<&dyn Error> = Vec::with_capacity(MAX_FRAMES);
        let mut details = Self::default();
        let mut frame = &mut details;
        for cause in error.chain().take(MAX_FRAMES) {
            if seen.iter().any(|prior| ptr::eq(*prior, cause)) {
                break;
            }
            if !seen.is_empty() {
                frame = frame.inner_failure.insert(Box::default());
            }
            seen.push(cause);
            frame.error_type = "RustError".into();
            frame.error_message = cause.to_string();
            match provider(cause) {
                Ok(Value::Null) => {}
                Ok(Value::Object(fields)) => {
                    let Some(properties) = fields.into_iter().map(property).collect::<Option<_>>()
                    else {
                        warn(INVALID);
                        continue;
                    };
                    frame.properties = properties;
                }
                Ok(_) => warn(INVALID),
                Err(_) => warn("ExceptionPropertiesProvider failed while processing RustError."),
            }
        }
        details
    }

    /// Decode this frame's protobuf properties as JSON, preserving absent properties.
    #[must_use]
    pub fn to_json_properties(&self) -> Option<Value> {
        (!self.properties.is_empty()).then(|| json_object(&self.properties))
    }
}

fn property((name, value): (String, Value)) -> Option<(String, ProtoValue)> {
    Some((name, to_proto(value)?))
}

fn to_proto(value: Value) -> Option<ProtoValue> {
    Some(match value {
        Value::Null => Kind::NullValue(NullValue::NullValue.into()).into(),
        Value::Bool(value) => value.into(),
        Value::Number(value) => value.as_f64()?.into(),
        Value::String(value) => value.into(),
        Value::Array(items) => items
            .into_iter()
            .map(to_proto)
            .collect::<Option<Vec<_>>>()?
            .into(),
        Value::Object(fields) => Kind::StructValue(Struct {
            fields: fields.into_iter().map(property).collect::<Option<_>>()?,
        })
        .into(),
    })
}

fn json_object<'a>(fields: impl IntoIterator<Item = (&'a String, &'a ProtoValue)>) -> Value {
    Value::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.clone(), to_json(value)))
            .collect(),
    )
}

fn to_json(value: &ProtoValue) -> Value {
    match &value.kind {
        None | Some(Kind::NullValue(_)) => Value::Null,
        Some(Kind::BoolValue(value)) => Value::Bool(*value),
        Some(Kind::NumberValue(value)) => Value::from(*value),
        Some(Kind::StringValue(value)) => Value::String(value.clone()),
        Some(Kind::ListValue(list)) => Value::Array(list.values.iter().map(to_json).collect()),
        Some(Kind::StructValue(object)) => json_object(&object.fields),
    }
}

impl TaskFailureDetails {
    /// Check this frame against a qualified Python exception and its loaded subclasses.
    ///
    /// Supply trusted (base, subclass) qualified names from the worker. No type
    /// is loaded from the failure. Legacy bare names on the wire still match.
    /// For a string comparison without inheritance use [Self::is_error_type].
    #[must_use]
    pub fn is_python_exception(&self, name: &str, subclasses: &[(&str, &str)]) -> bool {
        let mut pending = vec![name];
        let mut visited = std::collections::HashSet::new();
        while let Some(candidate) = pending.pop() {
            if !candidate.contains('.') || !visited.insert(candidate) {
                continue;
            }
            if self.is_error_type(candidate) {
                return true;
            }
            pending.extend(
                subclasses
                    .iter()
                    .filter_map(|&(base, child)| (base == candidate).then_some(child)),
            );
        }
        false
    }
}
