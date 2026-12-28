//! Activity metadata and inline work-item execution for durabletask-go/task.
//! Worker fields are local to an invocation. Replay only reads durable metadata.

mod recovery;

use super::{Context, decode, failure, local_wait::Key, recorded_failure, task_registry::Codec};
use crate::tracing::SpanContext;
use crate::{
    retry_policy::{RetryOptions, RetryPolicy},
    rollover::RolloverProtocol,
    wire::{
        ActivityRequest, ActivityResponse, CreateInstanceRequest, OrchestratorAction,
        ScheduleTaskAction, orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

type Tags = HashMap<String, String>;

/// Caller data captured for an activity. The default inherits the workflow version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActivityCall {
    /// Serialized input, including JSON quoting if applicable.
    pub input: Option<String>,
    /// An explicit empty version disables version inheritance.
    pub version: Option<String>,
    tags: Tags,
}

impl ActivityCall {
    /// Snapshot user tags. A matching key overrides the workflow tag.
    ///
    /// # Errors
    /// Returns the first empty or reserved key in lexical order.
    pub fn with_tags(mut self, tags: &Tags) -> Result<Self> {
        if let Some(key) = tags
            .keys()
            .filter(|key| key.is_empty() || crate::tags::reserved(key))
            .min()
        {
            ensure!(!key.is_empty(), "activity tag key cannot be empty");
            bail!("activity tag {key:?} uses a reserved prefix");
        }
        self.tags.clone_from(tags);
        Ok(self)
    }
}

impl Context<'_> {
    pub(super) fn activity_action(
        &self,
        name: &str,
        call: &ActivityCall,
    ) -> Result<ScheduleTaskAction> {
        ensure!(self.protocol == RolloverProtocol::Go, "expected Go replay");
        ensure!(
            !name.is_empty() && self.activities.contains(&name),
            "unregistered activity"
        );
        let mut metadata = CreateInstanceRequest::default();
        metadata.add_context_fields(&self.context_fields().clone().into_iter().collect())?;
        metadata.add_tags(&self.workflow.tags)?;
        metadata.add_tags(&call.tags)?;
        Ok(ScheduleTaskAction {
            name: name.into(),
            version: call
                .version
                .clone()
                .or_else(|| (!self.version.is_empty()).then(|| self.version.to_owned())),
            input: call.input.clone(),
            tags: metadata.tags,
            ..Default::default()
        })
    }

    /// Queue an activity that the workflow does not wait for. Replay discards
    /// its result, wherever it arrives.
    ///
    /// # Errors
    /// Rejects invalid registration, inconsistent history and inactive turns.
    pub fn schedule_activity(&mut self, name: &str, call: &ActivityCall) -> Result<()> {
        let id = self.next_id;
        self.queue_activity(name, call)?;
        self.unawaited.start(Key::Activity(id), id);
        Ok(())
    }

    // The caller owns the result.
    pub(super) fn queue_activity(&mut self, name: &str, call: &ActivityCall) -> Result<()> {
        let action = Action::ScheduleTask(self.activity_action(name, call)?);
        self.schedule_inherited(action, call.version.is_none())
    }

    pub(super) fn schedule_unawaited(&mut self, action: Action) -> Result<()> {
        self.schedule_inherited(action, false)
    }

    pub(super) fn schedule_inherited(
        &mut self,
        mut action: Action,
        implicit_version: bool,
    ) -> Result<()> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "inactive turn"
        );
        let next = self.next_schedule()?;
        if let Some((_, record)) = &next {
            // Old Go records predate inherited versions.
            // Only normalize implicit defaults during historical replay.
            if self.is_replaying() && implicit_version {
                use crate::wire::history_event::EventType as Event;
                match (&mut action, record) {
                    (Action::ScheduleTask(a), Event::TaskScheduled(e)) if e.version.is_none() => {
                        a.version = None
                    }
                    (
                        Action::CreateSubOrchestration(a),
                        Event::SubOrchestrationInstanceCreated(e),
                    ) if a.version.is_some() && e.version.is_none() => {
                        a.version = None;
                    }
                    _ => {}
                }
            }
            self.accept_action(action, None, next)?;
        } else {
            let id = self.next_id;
            self.next_id = id.checked_add(1).context("action ID overflow")?;
            // The ordered pending list precedes the terminal decision.
            self.queued_actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(action),
            });
        }
        Ok(())
    }

    /// Await an activity with a fixed snapshot of caller data across all attempts.
    ///
    /// # Errors
    /// Propagate suspension, invalid history, policy errors and task failures with `?`.
    pub fn call_activity(
        &mut self,
        name: &str,
        call: &ActivityCall,
        retry: Option<&RetryPolicy>,
    ) -> Result<Value> {
        self.call_activity_encoded(name, call, retry, None)
    }

    pub(super) fn call_activity_encoded(
        &mut self,
        name: &str,
        call: &ActivityCall,
        retry: Option<&RetryPolicy>,
        codec: Option<Codec<'_>>,
    ) -> Result<Value> {
        let task = self.activity_action(name, call)?;
        let once = RetryPolicy {
            max_attempts: 1,
            initial_retry_interval_ns: 1,
            ..Default::default()
        };
        let options = RetryOptions::activity(retry.unwrap_or(&once))?;
        match self.attempts(name, &options, |_| Action::ScheduleTask(task.clone()))? {
            Ok(result) => match codec {
                Some(codec) => Ok(codec
                    .deserialize(result.as_deref())?
                    .into_typed()?
                    .unwrap_or_default()),
                None => decode(result),
            },
            Err((id, details)) => Err(recorded_failure(name, id, details)),
        }
    }
}

/// An explicit host identity can contain details absent from a work item.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestrationIdentity {
    /// Owning orchestration instance.
    pub instance_id: String,
    /// Workflow name, if known.
    pub name: String,
    /// Workflow version, if known.
    pub version: String,
    /// Parent of the owning orchestration, if known.
    pub parent_instance_id: String,
}

/// Native identity from the activity work item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ActivityIdentity<'a> {
    /// The work item's instance, even if the host supplies an explicit identity.
    pub instance_id: &'a str,
    /// Scheduled activity name.
    pub name: &'a str,
    /// Scheduled activity version, or the empty string.
    pub version: &'a str,
    /// Sequence number of this attempt.
    pub task_id: i32,
}

/// Local options for dispatching hydrated activity work items.
#[derive(Clone, Default)]
pub struct ActivityHost<'a> {
    /// Explicit orchestration metadata supplied by the host.
    pub orchestration: Option<OrchestrationIdentity>,
    /// Defaults that persisted fields override.
    pub fields: Tags,
    /// Optional host log sink.
    pub logger: Option<&'a dyn Fn(&str)>,
}

/// Host-owned activity lifetime. Neither field is copied into replay history.
#[derive(Clone, Debug)]
pub struct ActivityLifetime {
    /// Absolute host deadline, independent of the orchestration clock.
    pub deadline: Option<std::time::Instant>,
    /// A true value requests cancellation of the operation.
    pub cancellation: tokio::sync::watch::Receiver<bool>,
}

tokio::task_local! {
    static CURRENT_LIFETIME: Option<ActivityLifetime>;
}

impl ActivityLifetime {
    /// Retrieve the host lifetime inside a synchronous activity helper. The
    /// receiver clone observes the same cancellation source as the handler.
    #[must_use]
    pub fn current() -> Option<Self> {
        CURRENT_LIFETIME.try_with(Clone::clone).ok().flatten()
    }

    pub(super) fn scope<T>(lifetime: Option<&Self>, run: impl FnOnce() -> T) -> T {
        CURRENT_LIFETIME.sync_scope(lifetime.cloned(), run)
    }
}

/// Context available for the duration of one handler invocation.
pub struct ActivityContext<'a> {
    lifetime: Option<&'a ActivityLifetime>,
    remote_parent: Option<SpanContext>,
    /// Explicit orchestration identity or the work item's instance alone.
    pub orchestration: &'a OrchestrationIdentity,
    /// Identity of this scheduled attempt.
    pub activity: ActivityIdentity<'a>,
    /// Merged host and durable fields.
    pub fields: Tags,
    logger: Option<&'a dyn Fn(&str)>,
}

impl ActivityContext<'_> {
    /// The same cancellation source and deadline supplied by the host.
    #[must_use]
    pub fn lifetime(&self) -> Option<&ActivityLifetime> {
        self.lifetime
    }

    /// Extracted remote identity. Restoring this parent starts no recording span.
    #[must_use]
    pub fn remote_parent(&self) -> Option<&SpanContext> {
        self.remote_parent.as_ref()
    }

    /// Send an informational message to the configured host logger.
    pub fn log(&self, message: &str) {
        if let Some(logger) = self.logger {
            logger(message);
        }
    }
}

impl ActivityHost<'_> {
    /// Execute an already routed inline request with its selected handler.
    /// The transport owns registration checks and the completion token.
    /// Input and handler errors become activity failures on the response.
    ///
    /// # Errors
    /// Rejects a work item without an owning instance.
    pub fn execute(
        &self,
        request: ActivityRequest,
        handler: impl FnOnce(&ActivityContext<'_>, Value) -> Result<Value>,
    ) -> Result<ActivityResponse> {
        self.execute_in(request, None, None, None, handler)
    }

    pub(super) fn execute_in(
        &self,
        request: ActivityRequest,
        lifetime: Option<&ActivityLifetime>,
        remote_parent: Option<SpanContext>,
        codec: Option<Codec<'_>>,
        handler: impl FnOnce(&ActivityContext<'_>, Value) -> Result<Value>,
    ) -> Result<ActivityResponse> {
        let instance_id = request
            .orchestration_instance
            .context("missing instance")?
            .instance_id;
        ensure!(!instance_id.is_empty(), "missing activity instance ID");
        let mut fields = self.fields.clone();
        fields.extend(crate::context_fields(&request.tags));
        let fallback;
        let orchestration = match &self.orchestration {
            Some(identity) => identity,
            None => {
                fallback = OrchestrationIdentity {
                    instance_id: instance_id.clone(),
                    ..Default::default()
                };
                &fallback
            }
        };
        let context = ActivityContext {
            lifetime,
            remote_parent,
            orchestration,
            activity: ActivityIdentity {
                instance_id: &instance_id,
                name: &request.name,
                version: request.version.as_deref().unwrap_or_default(),
                task_id: request.task_id,
            },
            fields,
            logger: self.logger,
        };
        let outcome = (|| -> Result<Option<String>> {
            let input = match codec {
                Some(codec) => codec
                    .deserialize(request.input.as_deref())?
                    .into_typed()?
                    .unwrap_or_default(),
                None => decode(request.input)?,
            };
            let invoke = || ActivityLifetime::scope(lifetime, || handler(&context, input));
            let value = match context.remote_parent() {
                Some(parent) => parent.scope(invoke),
                None => invoke(),
            }?;
            match codec {
                Some(codec) => codec.serialize(Some(&value)),
                None => Ok(Some(value.to_string())),
            }
        })();
        let mut response = ActivityResponse {
            instance_id,
            task_id: request.task_id,
            ..Default::default()
        };
        match outcome {
            Ok(encoded) => response.result = encoded,
            Err(error) => response.failure_details = Some(failure(error)),
        }
        Ok(response)
    }
}
