//! Durable client failures and wait retry classification.
// Adapted from Microsoft durabletask-go/client/grpc_errors.go (MIT).
use prost::Message;
use std::fmt;
use tonic::{Code, Status};

/// Durable service category. A rejected RPC retains its original [Status]
/// alongside this category for downcasting through [anyhow::Error].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientError {
    /// Invalid instance ID or request options.
    InvalidArgument,
    /// The orchestration instance could not be found.
    InstanceNotFound,
    /// The instance cannot be modified in its current state.
    InvalidState,
    /// The requested operation requires a completed instance.
    NotCompleted,
    /// An instance ID is already in use.
    DuplicateInstance,
    /// The configured task hub could not be found.
    TaskHubNotFound,
    /// The service does not support this request.
    FeatureNotSupported,
    /// The caller or service cancelled the operation.
    Cancelled,
    /// The RPC deadline elapsed.
    DeadlineExceeded,
    /// An RPC failure without a more specific durable category.
    Rpc,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidArgument => "invalid argument",
            Self::InstanceNotFound => "no such instance exists",
            Self::InvalidState => "orchestration is not in a valid state for this operation",
            Self::NotCompleted => "orchestration has not yet completed",
            Self::DuplicateInstance => "orchestration instance already exists",
            Self::TaskHubNotFound => "task hub not found",
            Self::FeatureNotSupported => "feature is not supported",
            Self::Cancelled => "context canceled",
            Self::DeadlineExceeded => "context deadline exceeded",
            Self::Rpc => "RPC failed",
        })
    }
}

impl std::error::Error for ClientError {}

// Decode only the fields used by durabletask-go's grpcerrors.Reason.
// Unknown fields, unrelated detail types and the original wire status remain intact.
#[derive(Clone, Message)]
struct RpcStatus {
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[derive(Clone, Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
}

fn durable_reason(status: &Status) -> Option<String> {
    let envelope = RpcStatus::decode(status.details()).ok()?;
    envelope.details.into_iter().find_map(|detail| {
        if !detail.type_url.ends_with("/google.rpc.ErrorInfo") {
            return None;
        }
        ErrorInfo::decode(detail.value.as_slice())
            .ok()
            .map(|info| info.reason)
    })
}

impl ClientError {
    fn classify(status: &Status) -> Self {
        match durable_reason(status).as_deref() {
            Some("DUPLICATE_INSTANCE") => Self::DuplicateInstance,
            Some("FEATURE_UNSUPPORTED") => Self::FeatureNotSupported,
            Some("INSTANCE_NOT_FOUND") => Self::InstanceNotFound,
            Some("INVALID_ARGUMENT") => Self::InvalidArgument,
            Some("INVALID_STATE") => Self::InvalidState,
            Some("NOT_COMPLETED") => Self::NotCompleted,
            Some("TASK_HUB_NOT_FOUND") => Self::TaskHubNotFound,
            _ => match status.code() {
                Code::AlreadyExists => Self::DuplicateInstance,
                Code::InvalidArgument => Self::InvalidArgument,
                Code::NotFound => Self::InstanceNotFound,
                Code::FailedPrecondition
                    if status
                        .message()
                        .starts_with("orchestration has not yet completed") =>
                {
                    Self::NotCompleted
                }
                Code::FailedPrecondition => Self::InvalidState,
                Code::Unimplemented => Self::FeatureNotSupported,
                Code::Cancelled => Self::Cancelled,
                Code::DeadlineExceeded => Self::DeadlineExceeded,
                _ => Self::Rpc,
            },
        }
    }
}

impl ClientError {
    /// Attach a durable category and operation while retaining the service status.
    /// Pass the caller's cancellation or deadline code if its context has ended.
    pub fn rpc(operation: &str, status: Status, caller: Option<Code>) -> anyhow::Error {
        let category = match (status.code(), caller) {
            (Code::Cancelled | Code::DeadlineExceeded | Code::Unknown, Some(Code::Cancelled)) => {
                Self::Cancelled
            }
            (
                Code::Cancelled | Code::DeadlineExceeded | Code::Unknown,
                Some(Code::DeadlineExceeded),
            ) => Self::DeadlineExceeded,
            _ => Self::classify(&status),
        };
        let label = category.to_string();
        let reason = status.message();
        let message = if category == Self::Rpc {
            format!("{operation}: {reason}")
        } else if reason.is_empty() || reason == label {
            format!("{operation}: {label}")
        } else {
            let detail = reason
                .strip_prefix(&label)
                .and_then(|s| s.strip_prefix(": "))
                .unwrap_or(reason);
            format!("{operation}: {label}: {detail}")
        };
        anyhow::Error::new(status)
            .context(category)
            .context(message)
    }

    pub(crate) fn service(operation: &str, error: anyhow::Error) -> anyhow::Error {
        match error.downcast::<Status>() {
            Ok(status) => Self::rpc(operation, status, None),
            Err(other) => other,
        }
    }
}

/// Whether a server-side wait failure permits another long poll.
/// Check the caller's own cancellation and deadline before retrying.
#[must_use]
pub fn retryable_wait_rpc_error(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Cancelled
            | Code::DeadlineExceeded
            | Code::ResourceExhausted
            | Code::Aborted
            | Code::Internal
            | Code::Unavailable
            | Code::Unknown
    )
}
