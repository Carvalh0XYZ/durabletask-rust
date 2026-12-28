//! Go ExecuteScheduleOperationOrchestrator, restricted to schedule entities.
use crate::{
    Context, EntityId, Workflow, entity_dispatch::OperationFailure, wire::TaskFailureDetails,
};
use anyhow::{Result, bail};
use serde_json::Value;

/// Unversioned system workflow for the Go schedule client.
///
/// Run with [`crate::Client::work`] alongside a separate schedule entity
/// worker. Each client mutation calls one entity and awaits its reply.
pub struct ScheduleOperation;

/// Build the failure that a schedule client reads as a validation error.
pub(super) fn invalid(message: &str) -> anyhow::Error {
    OperationFailure(TaskFailureDetails {
        error_type: "ScheduleClientValidationException".into(),
        error_message: format!("schedule validation failed: {message}"),
        properties: [(
            "message".into(),
            prost_types::Value::from(message.to_owned()),
        )]
        .into(),
        ..Default::default()
    })
    .into()
}

impl Workflow for ScheduleOperation {
    const NAME: &'static str = "ExecuteScheduleOperationOrchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let op = input["OperationName"]
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("operation name is required"))?;
        let target = input["EntityId"]
            .as_str()
            .and_then(|s| s.parse::<EntityId>().ok())
            .filter(|id| id.name() == "schedule" && !id.key().is_empty())
            .ok_or_else(|| invalid("schedule entity ID is required"))?;
        ctx.call_entity(&target, op, input.get("Input").filter(|v| !v.is_null()))
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("schedule operation has no activities")
    }
}
