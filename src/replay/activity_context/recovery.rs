//! Structured activity failures across Go task replay and worker boundaries.
use super::{ActivityCall, ActivityContext, ActivityHost, Context, decode};
use crate::{
    entity_dispatch::OperationFailure,
    failure_properties::{DurableError, from_error},
    retry_policy::{RetryOptions, RetryPolicy},
    wire::{
        ActivityRequest, ActivityResponse, TaskFailureDetails,
        orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::Result;
use serde_json::Value;

impl Context<'_> {
    /// Run a Go activity with the normal retry engine and preserve the last
    /// attempt's structured failure as the cause of the enclosing task failure.
    ///
    /// # Errors
    /// Propagate suspension, mismatches, invalid policy and activity failures.
    pub fn call_activity_detailed(
        &mut self,
        name: &str,
        call: &ActivityCall,
        policy: &RetryPolicy,
    ) -> Result<Value> {
        let action = self.activity_action(name, call)?;
        let options = RetryOptions::activity(policy)?;
        match self.attempts(name, &options, |_| Action::ScheduleTask(action.clone()))? {
            Ok(raw) => decode(raw),
            Err((id, details)) => {
                let failure = DurableError::TaskFailed {
                    name: name.into(),
                    id,
                    details: Box::new(details),
                };
                let failure = anyhow::Error::new(failure);
                let details = from_error(&failure, |_| Default::default());
                Err(failure.context(OperationFailure(details)))
            }
        }
    }
}

impl ActivityHost<'_> {
    /// Execute a routed callback that supplies its own durable failure details.
    /// The host retains ownership of input decoding and response identity.
    ///
    /// # Errors
    /// Rejects a work item with no owning instance. Decode failures and
    /// handler failures are returned in the activity response.
    pub fn execute_detailed(
        &self,
        request: ActivityRequest,
        handler: impl FnOnce(&ActivityContext<'_>, Value) -> Result<Value, Box<TaskFailureDetails>>,
    ) -> Result<ActivityResponse> {
        let mut failure = None;
        let mut response = self.execute(request, |ctx, input| match handler(ctx, input) {
            Ok(value) => Ok(value),
            Err(details) => {
                failure = Some(*details);
                Ok(Value::Null)
            }
        })?;
        if let Some(details) = failure {
            response.result = None;
            response.failure_details = Some(details);
        }
        Ok(response)
    }
}
