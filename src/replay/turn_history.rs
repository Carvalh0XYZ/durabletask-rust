//! History and work-item limits for inline Go replay.
//!
//! Adapted from durabletask-go/task/{history,orchestrator,executor}.go
//! (licenses/go.txt). The total history includes all supplied records. The
//! service acknowledgement counts only newly admitted work. Old history
//! always replays in full. Pass [`Turn::usage`] to a workflow that manages
//! its own checkpoint. Otherwise configure [`Turn::on_limit`] for blocked turns.

use super::{BufferedEvent, Context};
use crate::{
    Workflow, replay_turn,
    retry_policy::RetryMetric,
    rollover::{ContinueAsNew, RolloverProtocol},
    wire::{
        CompleteOrchestrationAction, CreateInstanceRequest, HistoryEvent, OrchestrationStatus,
        OrchestratorAction, OrchestratorRequest, OrchestratorResponse, TaskFailureDetails,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    },
};
use anyhow::{Context as _, Result};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    error::Error,
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
};

/// Independent history and service budgets. Zero disables the corresponding limit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Limits {
    /// Maximum length of the complete supplied history.
    pub max_history_events: usize,
    /// Maximum number of new service events admitted before redelivery.
    pub max_events_per_turn: usize,
}

/// Immutable snapshot taken before truncating the incoming work item.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Usage {
    /// Total number of old and new records, including markers and the unread tail.
    pub history_length: usize,
    /// New work admitted for this turn, excluding control markers.
    pub processed_events: usize,
    /// Effective budgets.
    pub limits: Limits,
}

impl Usage {
    /// Equality is allowed. Only a strictly larger history exceeds the budget.
    #[must_use]
    pub fn history_limit_exceeded(self) -> bool {
        self.limits.max_history_events != 0 && self.history_length > self.limits.max_history_events
    }
}

/// Metadata delivered to a post-replay observer.
#[derive(Clone, Copy, Debug)]
pub struct HistoryMetric<'a> {
    /// Instance being replayed.
    pub instance_id: &'a str,
    /// Registered workflow name.
    pub name: &'a str,
    /// Registered workflow version.
    pub version: &'a str,
    /// History length, service usage and budgets.
    pub usage: Usage,
}

/// Input to a deterministic checkpoint handler.
#[derive(Clone, Copy, Debug)]
pub struct LimitInfo<'a> {
    /// Current instance.
    pub instance_id: &'a str,
    /// Registered workflow name.
    pub name: &'a str,
    /// Registered workflow version.
    pub version: &'a str,
    /// Original execution input before JSON decoding.
    pub serialized_input: Option<&'a str>,
    /// Number of undelivered external events retained by a checkpoint.
    pub unprocessed_event_count: usize,
    /// Full supplied length and actual work admitted.
    pub usage: Usage,
}

/// Common cause of all history budget failures.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct HistoryLimitExceeded;

impl fmt::Display for HistoryLimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("orchestration history limit exceeded")
    }
}
impl Error for HistoryLimitExceeded {}

/// Local diagnostic for a non-retryable HistoryLimitExceeded decision.
#[derive(Debug)]
pub struct HistoryLimitError {
    /// Current instance.
    pub instance_id: String,
    /// Length and budgets at the failure.
    pub usage: Usage,
    /// Handler or carryover error, if a handler was configured.
    pub policy_error: Option<String>,
}

impl fmt::Display for HistoryLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{HistoryLimitExceeded} for instance {:?}: history={} max_history={}",
            self.instance_id, self.usage.history_length, self.usage.limits.max_history_events
        )?;
        if let Some(reason) = &self.policy_error {
            write!(f, ": history limit handler failed: {reason}")?;
        }
        Ok(())
    }
}

impl Error for HistoryLimitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&HistoryLimitExceeded)
    }
}

/// Service response and its optional local history failure.
#[derive(Debug)]
#[must_use]
pub struct Outcome {
    /// Return this response to the service, including the optional partial count.
    pub response: OrchestratorResponse,
    /// Preserves the typed cause locally when a budget failure was emitted.
    pub limit_error: Option<HistoryLimitError>,
}

/// Collect undelivered external events in Go's queue order. Preserve the
/// original wire envelopes and ignore timer, lifecycle and other records.
pub fn unprocessed_events(
    buffered: impl IntoIterator<Item = HistoryEvent>,
    resumed: impl IntoIterator<Item = HistoryEvent>,
    suspended: impl IntoIterator<Item = HistoryEvent>,
    unread: impl IntoIterator<Item = HistoryEvent>,
) -> impl Iterator<Item = HistoryEvent> {
    buffered
        .into_iter()
        .chain(resumed)
        .chain(suspended)
        .chain(unread)
        .filter(|event| matches!(event.event_type, Some(Event::EventRaised(_))))
}

fn counts(event: &HistoryEvent) -> bool {
    !matches!(
        event.event_type,
        Some(
            Event::OrchestratorStarted(_)
                | Event::OrchestratorCompleted(_)
                | Event::GenericEvent(_)
                | Event::ExecutionRewound(_)
                | Event::ExecutionTerminated(_)
                | Event::ExecutionSuspended(_)
                | Event::ExecutionResumed(_)
        )
    )
}

type Handler<'a> = dyn Fn(&LimitInfo<'_>) -> Result<Option<Value>> + 'a;
type Observer<'a> = dyn Fn(&HistoryMetric<'_>) + 'a;

/// A prepared delivery. Construct a fresh turn for each redelivery.
#[must_use]
pub struct Turn<'a> {
    request: OrchestratorRequest,
    usage: Usage,
    tail: Vec<HistoryEvent>,
    handler: Option<&'a Handler<'a>>,
    observer: Option<&'a Observer<'a>>,
}

impl<'a> Turn<'a> {
    /// Admit new work up to the first over-budget service event. Control
    /// records before that event still take effect, including termination.
    pub fn new(mut request: OrchestratorRequest, limits: Limits) -> Self {
        let history_length = request.past_events.len() + request.new_events.len();
        let mut processed_events = 0;
        let cut = request.new_events.iter().position(|event| {
            if !counts(event) {
                return false;
            }
            if limits.max_events_per_turn != 0 && processed_events == limits.max_events_per_turn {
                return true;
            }
            processed_events += 1;
            false
        });
        let tail = cut
            .map(|at| request.new_events.split_off(at))
            .unwrap_or_default();
        // Generic markers carry no Go workflow operation. Keep them in the
        // original length while removing them from sequential action matching.
        for records in [&mut request.past_events, &mut request.new_events] {
            records.retain(|event| !matches!(event.event_type, Some(Event::GenericEvent(_))));
        }
        Self {
            request,
            usage: Usage {
                history_length,
                processed_events,
                limits,
            },
            tail,
            handler: None,
            observer: None,
        }
    }

    // Only the admitted prefix can finish spans in this delivery.
    pub(crate) fn into_admitted(self) -> Result<(OrchestratorRequest, Option<i32>)> {
        let count = (!self.tail.is_empty())
            .then(|| i32::try_from(self.usage.processed_events))
            .transpose()
            .context("processed event count exceeds i32")?;
        Ok((self.request, count))
    }

    /// Read the same snapshot that the handler and observer receive.
    #[must_use]
    pub fn usage(&self) -> Usage {
        self.usage
    }

    /// Supply the new input for automatic rollover. A handler must be
    /// deterministic and side-effect free. Returning None omits the input.
    pub fn on_limit(mut self, handler: &'a Handler<'a>) -> Self {
        self.handler = Some(handler);
        self
    }

    /// Observe usage after a validated replay. Observer unwinds cannot change the decision.
    pub fn on_history(mut self, observer: &'a Observer<'a>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Run a single inline Go delivery with these budgets.
    ///
    /// # Errors
    /// Propagates replay mismatches, invalid metadata and service count overflow.
    /// Policy failures are returned as terminal actions in [`Outcome`].
    pub fn replay<W: Workflow>(self, workflow: &W) -> Result<Outcome> {
        let Self {
            request,
            usage,
            tail,
            handler,
            observer,
        } = self;
        let partial = !tail.is_empty();
        let exceeded = usage.history_limit_exceeded();
        let start = if exceeded {
            request
                .past_events
                .iter()
                .chain(&request.new_events)
                .find_map(|record| {
                    if let Some(Event::ExecutionStarted(start)) = &record.event_type {
                        Some((start.input.clone(), start.tags.clone()))
                    } else {
                        None
                    }
                })
        } else {
            None
        };
        let capture = Capture {
            workflow,
            exceeded,
            blocked: RefCell::new(None),
            tail: RefCell::new(tail),
            keep: Cell::new(false),
        };
        let mut response = replay_turn(&capture, request)?;
        let mut limit_error = None;
        if let Some(blocked) = capture.blocked.into_inner() {
            let (input, tags) = start.context("missing workflow start")?;
            let events = blocked.events;
            let info = LimitInfo {
                instance_id: &response.instance_id,
                name: W::NAME,
                version: W::VERSION,
                serialized_input: input.as_deref(),
                unprocessed_event_count: events.len(),
                usage,
            };
            let decision = checkpoint(handler, &info, events, blocked.id, &tags)?;
            let (action, error) = decision;
            let panic = matches!(&action.orchestrator_action_type,
                Some(Action::CompleteOrchestration(end)) if end.failure_details.as_ref()
                    .is_some_and(|details| details.error_type == "OrchestratorPanic"));
            if !blocked.suspended || panic {
                response.actions.extend(blocked.suspended_actions);
                if let Some(locks) = blocked.locks {
                    let Some(Action::CompleteOrchestration(end)) = action.orchestrator_action_type
                    else {
                        anyhow::bail!("expected terminal checkpoint")
                    };
                    response
                        .actions
                        .extend(locks.into_actions(action.id, Some(end))?);
                    response.actions.sort_by_key(|action| action.id);
                } else {
                    response.actions.push(action);
                }
                limit_error = error;
            }
        } else if capture.keep.get()
            && let Some(Action::CompleteOrchestration(end)) = response
                .actions
                .last_mut()
                .and_then(|action| action.orchestrator_action_type.as_mut())
            && end.orchestration_status == OrchestrationStatus::ContinuedAsNew as i32
        {
            // Replay already carried the admitted prefix. Append only the unread tail.
            end.carryover_events
                .extend(unprocessed_events([], [], [], capture.tail.into_inner()));
        }
        let terminal = response.actions.iter().any(|action| {
            matches!(
                action.orchestrator_action_type,
                Some(Action::CompleteOrchestration(_))
            )
        });
        if partial && !terminal {
            response.num_events_processed = Some(
                usage
                    .processed_events
                    .try_into()
                    .context("processed event count exceeds i32")?,
            );
        }
        if let Some(observer) = observer {
            let metric = HistoryMetric {
                instance_id: &response.instance_id,
                name: W::NAME,
                version: W::VERSION,
                usage,
            };
            let _ = catch_unwind(AssertUnwindSafe(|| observer(&metric)));
        }
        Ok(Outcome {
            response,
            limit_error,
        })
    }
}

fn checkpoint(
    handler: Option<&Handler<'_>>,
    info: &LimitInfo<'_>,
    events: Vec<HistoryEvent>,
    id: i32,
    tags: &HashMap<String, String>,
) -> Result<(OrchestratorAction, Option<HistoryLimitError>)> {
    let limit = info.usage.limits.max_history_events;
    let policy_error = if let Some(handler) = handler {
        let result = catch_unwind(AssertUnwindSafe(|| handler(info)));
        match result {
            Err(_) => Some("handler panicked".to_owned()),
            Ok(Err(error)) => match error.downcast::<crate::task_runtime::FinalizationPanic>() {
                Ok(panic) => {
                    let end = CompleteOrchestrationAction {
                        orchestration_status: OrchestrationStatus::Failed.into(),
                        failure_details: Some(panic.0),
                        ..Default::default()
                    };
                    return Ok((
                        OrchestratorAction {
                            id,
                            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
                        },
                        None,
                    ));
                }
                Err(error) => Some(error.to_string()),
            },
            Ok(Ok(_)) if events.len().saturating_add(2) > limit => Some(format!(
                "continue-as-new would retain {} external event(s) and exceed MaxHistoryEvents={limit}",
                events.len()
            )),
            Ok(Ok(input)) => {
                let next = ContinueAsNew {
                    input,
                    keep_events: true,
                    new_version: None,
                };
                return Ok((
                    next.into_action(id, RolloverProtocol::Go, tags, events)?,
                    None,
                ));
            }
        }
    } else {
        None
    };
    let error = HistoryLimitError {
        instance_id: info.instance_id.to_owned(),
        usage: info.usage,
        policy_error,
    };
    let mut metadata = CreateInstanceRequest::default();
    metadata.add_tags(&crate::user_tags(tags))?;
    let end = CompleteOrchestrationAction {
        orchestration_status: OrchestrationStatus::Failed.into(),
        tags: metadata.tags,
        failure_details: Some(TaskFailureDetails {
            error_type: "HistoryLimitExceeded".into(),
            error_message: error.to_string(),
            is_non_retriable: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    Ok((
        OrchestratorAction {
            id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
        },
        Some(error),
    ))
}

struct Blocked {
    locks: Option<crate::entity_locks::EntityLocks>,
    suspended_actions: Vec<OrchestratorAction>,
    id: i32,
    suspended: bool,
    events: Vec<HistoryEvent>,
}

// At a blocking wait the replay cursor has exhausted the admitted records.
// Capture only undelivered queues and defer the decision until replay validates.
struct Capture<'a, W> {
    workflow: &'a W,
    exceeded: bool,
    blocked: RefCell<Option<Blocked>>,
    tail: RefCell<Vec<HistoryEvent>>,
    keep: Cell<bool>,
}

impl<W: Workflow> Workflow for Capture<'_, W> {
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;

    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        let outcome = self.workflow.run(ctx, input);
        self.keep
            .set(ctx.rollover.as_ref().is_some_and(|next| next.keep_events));
        if self.exceeded
            && ctx.waiting
            && ctx.rollover.is_none()
            && ctx.lifecycle.terminated.is_none()
            && ctx.mismatch.is_none()
        {
            let events = unprocessed_events(
                ctx.buffered.drain(..).map(BufferedEvent::into_record),
                ctx.lifecycle.resumed.drain(..).map(|(event, _)| event),
                ctx.lifecycle.held.drain(..).map(|(event, _)| event),
                self.tail.take(),
            )
            .collect();
            self.blocked.replace(Some(Blocked {
                locks: ctx.locks.take(),
                suspended_actions: if ctx.lifecycle.suspended {
                    std::mem::take(&mut ctx.queued_actions)
                } else {
                    Vec::new()
                },
                id: ctx.next_id,
                suspended: ctx.lifecycle.suspended,
                events,
            }));
        }
        outcome
    }

    fn on_retry(&self, metric: RetryMetric) {
        self.workflow.on_retry(metric);
    }

    fn activity(&self, instance: &str, id: i32, name: &str, input: Value) -> Result<Value> {
        self.workflow.activity(instance, id, name, input)
    }
}
