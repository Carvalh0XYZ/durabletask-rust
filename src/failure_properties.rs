//! Go-compatible conversion of native and durable failures into task failure details.

use crate::wire::TaskFailureDetails;
use prost::Message;
use prost_types::{NullValue, Struct, Timestamp, TimestampError, Value as ProtoValue, value::Kind};
use serde_json::{Value, json};
use std::{collections::BTreeMap, error::Error, fmt};

const MAX_DEPTH: usize = 32;
const TRUNCATED: &str = "go.propertiesTruncated";
type Cause = dyn Error + 'static;

/// Durable task markers that survive wrapping and joining native errors.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum DurableError {
    /// A task returned durable failure details.
    TaskFailed {
        /// Scheduled task name.
        name: String,
        /// Scheduled task ID.
        id: i32,
        /// Failure received from the task.
        details: Box<TaskFailureDetails>,
    },
    /// The task and worker versions failed strict matching.
    StrictVersionMismatch {
        /// Version requested by the task.
        task_version: String,
        /// Version registered by the worker.
        worker_version: String,
    },
}

impl fmt::Display for DurableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TaskFailed { name, id, details } => {
                write!(
                    f,
                    "Task '{name}' (#{id}) failed with an unhandled exception"
                )?;
                if details.error_message.is_empty() {
                    f.write_str(".")
                } else {
                    write!(f, ": {}", details.error_message)
                }
            }
            Self::StrictVersionMismatch {
                task_version,
                worker_version,
            } => write!(
                f,
                "task version {task_version:?} does not match worker version {worker_version:?} using strategy 1"
            ),
        }
    }
}

impl Error for DurableError {}

/// An error that another attempt cannot repair.
///
/// Return it from an activity or a workflow, with or without more context. The
/// scheduler records the failure as non-retriable, and no retry policy runs
/// the task again.
///
/// # Examples
///
/// ```
/// use anyhow::Context as _;
/// use durabletask::failure_properties::{PermanentError, from_error};
/// let refused: anyhow::Result<()> =
///     Err(PermanentError::new(anyhow::Error::msg("unknown account")).into());
/// let error = refused.context("cannot book").unwrap_err();
/// let wire = from_error(&error, |_| Default::default());
/// assert!(wire.is_non_retriable);
/// ```
#[derive(Debug)]
pub struct PermanentError(anyhow::Error);

impl PermanentError {
    /// Mark an error as permanent. Its message and causes stay the same.
    pub fn new(error: impl Into<anyhow::Error>) -> Self {
        Self(error.into())
    }
}

impl fmt::Display for PermanentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for PermanentError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Convert an optional display value, preserving a missing value as JSON null.
#[must_use]
pub fn display_property(value: Option<&impl fmt::Display>) -> Value {
    value.map_or(Value::Null, |v| Value::String(v.to_string()))
}

/// Encode an instant in Go's `dt:` format with its original UTC offset.
///
/// # Errors
/// Returns [`TimestampError::InvalidDateTime`] for an invalid timestamp or offset.
pub fn time_property(instant: Timestamp, offset_minutes: i32) -> Result<Value, TimestampError> {
    let invalid = TimestampError::InvalidDateTime;
    if !(-1439..=1439).contains(&offset_minutes) || !(0..1_000_000_000).contains(&instant.nanos) {
        return Err(invalid);
    }
    let seconds = instant
        .seconds
        .checked_add(i64::from(offset_minutes) * 60)
        .ok_or(invalid)?;
    if !(-62_135_596_800..=253_402_300_799).contains(&seconds) {
        return Err(TimestampError::InvalidDateTime);
    }
    let local = Timestamp { seconds, ..instant }.to_string();
    let date = local.trim_end_matches('Z');
    let date = if instant.nanos == 0 {
        date
    } else {
        date.trim_end_matches('0')
    };
    let zone = if offset_minutes == 0 {
        "Z".to_owned()
    } else {
        let sign = if offset_minutes < 0 { '-' } else { '+' };
        let minutes = offset_minutes.unsigned_abs();
        format!("{sign}{:02}:{:02}", minutes / 60, minutes % 60)
    };
    Ok(Value::String(format!("dt:{date}{zone}")))
}

/// Convert an error with one shared property budget across all its causes.
///
/// The provider returns a sorted map for each native frame. Durable task
/// details supply their own properties. Python projections remain independent.
///
/// # Examples
///
/// ```
/// use durabletask::failure_properties::from_error;
/// let error = anyhow::Error::msg("boom");
/// let wire = from_error(&error, |_| Default::default());
/// assert_eq!(wire.error_message, "boom");
/// ```
#[must_use]
pub fn from_error(
    error: &anyhow::Error,
    mut provider: impl FnMut(&(dyn Error + 'static)) -> BTreeMap<String, Value>,
) -> TaskFailureDetails {
    project(error.as_ref(), &mut provider, 0, &mut Budget::default())
}

fn causes(error: &Cause) -> impl Iterator<Item = &Cause> {
    std::iter::successors(Some(error), |cause| (*cause).source()).take(MAX_DEPTH)
}

fn marker(error: &Cause) -> Option<&DurableError> {
    causes(error).find_map(|cause| cause.downcast_ref::<DurableError>())
}

fn frame(message: String, marker: Option<&DurableError>) -> TaskFailureDetails {
    let (error_type, is_non_retriable) = match marker {
        Some(DurableError::TaskFailed { details, .. }) => {
            ("TaskFailedException", details.is_non_retriable)
        }
        Some(DurableError::StrictVersionMismatch { .. }) => ("VersionMismatch", true),
        None => ("RustError", false),
    };
    TaskFailureDetails {
        error_type: error_type.into(),
        error_message: message,
        is_non_retriable,
        ..Default::default()
    }
}

fn project(
    error: &Cause,
    provider: &mut impl FnMut(&Cause) -> BTreeMap<String, Value>,
    depth: usize,
    budget: &mut Budget,
) -> TaskFailureDetails {
    if let Some(PermanentError(inner)) = error.downcast_ref()
        && depth + 1 < MAX_DEPTH
    {
        // The marker adds no frame of its own.
        let mut result = project(inner.as_ref(), provider, depth + 1, budget);
        result.is_non_retriable = true;
        return result;
    }
    let durable = marker(error);
    let mut result = frame(error.to_string(), durable);
    result.is_non_retriable |= causes(error).any(|cause| cause.is::<PermanentError>());
    budget.add(&mut result, provider(error));
    if depth + 1 < MAX_DEPTH {
        result.inner_failure = match durable {
            Some(DurableError::TaskFailed { details, .. }) => {
                Some(copy_details(details, depth + 1, budget))
            }
            Some(DurableError::StrictVersionMismatch { .. }) | None => error
                .source()
                .map(|source| Box::new(project(source, provider, depth + 1, budget))),
        };
    }
    result
}

fn copy_details(
    input: &TaskFailureDetails,
    depth: usize,
    budget: &mut Budget,
) -> Box<TaskFailureDetails> {
    let mut result = Box::new(TaskFailureDetails {
        error_type: input.error_type.clone(),
        error_message: input.error_message.clone(),
        stack_trace: input.stack_trace.clone(),
        is_non_retriable: input.is_non_retriable,
        ..Default::default()
    });
    if let Some(Value::Object(properties)) = input.to_json_properties() {
        budget.add(&mut result, properties.into_iter().collect());
    }
    if depth + 1 < MAX_DEPTH {
        result.inner_failure = input
            .inner_failure
            .as_deref()
            .map(|d| copy_details(d, depth + 1, budget));
    }
    result
}

/// Join errors in order, promoting a durable cause and keeping other branches as properties.
///
/// An empty slice has no failure and returns [`None`].
#[must_use]
pub fn from_joined(errors: &[anyhow::Error]) -> Option<TaskFailureDetails> {
    let (primary, cause) =
        errors
            .iter()
            .enumerate()
            .min_by_key(|(_, error)| match marker(error.as_ref()) {
                Some(DurableError::TaskFailed { .. }) => 0,
                Some(DurableError::StrictVersionMismatch { .. }) => 1,
                None => 2,
            })?;
    let durable = errors.iter().find_map(|error| marker(error.as_ref()));
    let message = errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let mut result = frame(message, durable);
    let mut budget = Budget::default();
    let mut empty = |_: &Cause| BTreeMap::new();
    result.inner_failure = Some(match marker(cause.as_ref()) {
        Some(DurableError::TaskFailed { details, .. }) => copy_details(details, 1, &mut budget),
        Some(DurableError::StrictVersionMismatch { .. }) | None => {
            Box::new(project(cause.as_ref(), &mut empty, 1, &mut budget))
        }
    });
    if errors.len() > 1 {
        let additional = errors
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != primary)
            .map(|(_, error)| {
                let branch = project(error.as_ref(), &mut empty, 1, &mut Budget::default());
                branch_property(&branch)
            })
            .collect();
        budget.add(
            &mut result,
            BTreeMap::from([("go.additionalErrors".into(), Value::Array(additional))]),
        );
    }
    Some(result)
}

fn branch_property(details: &TaskFailureDetails) -> Value {
    let mut value = json!({"type": details.error_type, "message": details.error_message});
    if let Some(stack) = &details.stack_trace
        && !stack.is_empty()
    {
        value["stackTrace"] = Value::String(stack.clone());
    }
    if details.is_non_retriable {
        value["isNonRetriable"] = Value::Bool(true);
    }
    if let Some(properties) = details.to_json_properties() {
        value["properties"] = properties;
    }
    if let Some(inner) = &details.inner_failure {
        value["innerFailure"] = branch_property(inner);
    }
    value
}

#[derive(Default)]
struct Budget {
    count: usize,
    bytes: usize,
    truncated: bool,
}

impl Budget {
    fn add(&mut self, frame: &mut TaskFailureDetails, properties: BTreeMap<String, Value>) {
        let mut truncated = false;
        for (key, value) in properties {
            let mut wire = property(value, 0);
            let mut size = key.len().saturating_add(wire.encoded_len());
            if size > 32 * 1024 {
                wire = "<property value truncated>".into();
                size = key.len().saturating_add(wire.encoded_len());
                truncated = true;
            }
            if self.count >= 64 || self.bytes.saturating_add(size) > 64 * 1024 {
                truncated = true;
                break;
            }
            self.count += 1;
            self.bytes += size;
            frame.properties.insert(key, wire);
        }
        if truncated && !self.truncated {
            frame.properties.insert(TRUNCATED.into(), true.into());
            self.truncated = true;
        }
    }
}

// Go bounds nesting before it measures the encoded value. The Python projection does not.
fn property(value: Value, depth: usize) -> ProtoValue {
    if depth >= 16 {
        return "<property nesting truncated>".into();
    }
    match value {
        Value::Null => Kind::NullValue(NullValue::NullValue.into()).into(),
        Value::Bool(value) => value.into(),
        Value::Number(value) => value
            .as_f64()
            .map_or_else(|| value.to_string().into(), ProtoValue::from),
        Value::String(value) => value.into(),
        Value::Array(items) => items
            .into_iter()
            .map(|item| property(item, depth + 1))
            .collect::<Vec<_>>()
            .into(),
        Value::Object(fields) => Kind::StructValue(Struct {
            fields: fields
                .into_iter()
                .map(|(k, v)| (k, property(v, depth + 1)))
                .collect(),
        })
        .into(),
    }
}
