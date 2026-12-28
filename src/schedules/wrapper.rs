//! Go ExecuteScheduledTaskOrchestrator from durabletaskscheduler/scheduled_tasks.go.
//! One wrapper instance owns one scheduled run, including all of its attempts.

use super::{ScheduleError, check_keys, check_target, operation::invalid};
use crate::{
    Context, Workflow,
    replay::ChildCall,
    scheduled_models::{ScheduleRetryPolicy, null_as_empty},
};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Input written by the schedule entity. Unknown options fail the run because
/// ignoring one would change how the target is delivered.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub(super) struct TaskRequest {
    pub(super) orchestration_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(super) orchestration_input: String,
    #[serde(default)]
    pub(super) orchestration_instance_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(super) orchestration_version: String,
    #[serde(
        default,
        deserialize_with = "null_as_empty",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub(super) tags: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_as_empty",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub(super) context_fields: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retry_policy: Option<ScheduleRetryPolicy>,
}

impl TaskRequest {
    fn check(&self) -> Result<(), ScheduleError> {
        if self.orchestration_name.is_empty() {
            return Err(ScheduleError::Validation(
                "orchestration name is required".into(),
            ));
        }
        // Each attempt of a retrying run derives its own ID from this instance.
        if self.retry_policy.is_none() {
            if self.orchestration_instance_id.is_empty() {
                return Err(ScheduleError::Validation(
                    "orchestration instance ID is required".into(),
                ));
            }
            check_target(&self.orchestration_instance_id)?;
        }
        check_keys("tag", &self.tags)?;
        check_keys("context field", &self.context_fields)
    }
}

/// Unversioned system workflow that starts one scheduled target with its tags,
/// context fields and retries.
///
/// Run with [`crate::Client::work`] on its own connection, alongside the
/// schedule entity worker, [`super::ScheduleOperation`] and the target worker.
/// It completes without a result and discards the target's output. A failed run
/// names the last attempt and keeps the target's failure as the inner failure.
pub struct ScheduledTask;

impl Workflow for ScheduledTask {
    const NAME: &'static str = "ExecuteScheduledTaskOrchestrator";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &[];

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let request: TaskRequest = serde_json::from_value(input)
            .map_err(|e| invalid(&format!("invalid scheduled task request: {e}")))?;
        request.check().map_err(|e| invalid(&e.to_string()))?;
        let retry = request
            .retry_policy
            .as_ref()
            .map(ScheduleRetryPolicy::policy);
        let present = |text: &str| (!text.is_empty()).then(|| text.to_owned());
        ctx.call_child(
            &ChildCall {
                name: request.orchestration_name,
                instance_id: match retry {
                    Some(_) => None,
                    None => Some(request.orchestration_instance_id),
                },
                version: present(&request.orchestration_version),
                input: present(&request.orchestration_input),
                tags: request.tags,
                context_fields: request.context_fields,
            },
            retry.as_ref(),
        )?;
        ctx.omit_result();
        Ok(Value::Null)
    }

    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        bail!("scheduled task wrapper has no activities")
    }
}
