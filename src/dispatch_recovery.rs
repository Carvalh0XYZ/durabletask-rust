//! Python-compatible settlement of inline orchestration deliveries.
//!
//! The stream owner passes one received work item to [dispatch], using [replay]
//! for a registered workflow. Its reset callback must stop intake on that stream.
//! Await settlement to completion, including when the caller requests shutdown.

use crate::{
    Client, Context, PythonExecutor, Workflow,
    entity_dispatch::OperationFailure,
    retry_policy::RetryMetric,
    wire::{
        AbandonOrchestrationTaskRequest, CompleteOrchestrationAction, OrchestrationStatus,
        OrchestratorAction, OrchestratorRequest, OrchestratorResponse, TaskFailureDetails,
        WorkItem, orchestrator_action::OrchestratorActionType as Action, work_item::Request,
    },
};
use anyhow::{Error, Result, bail};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    fmt::{self, Write as _},
    sync::Arc,
};

/// Control signals raised by a Python callback.
#[derive(Clone, Copy, Debug)]
pub enum Signal {
    /// asyncio.CancelledError
    Cancel,
    /// SystemExit
    Exit,
    /// KeyboardInterrupt
    Interrupt,
    /// GeneratorExit
    Close,
}

#[derive(Clone, Debug)]
enum Kind {
    Ordinary,
    Unexpected,
    Signal(Signal),
    Group {
        children: Vec<Exception>,
        ordinary: bool,
        control: bool,
    },
}

#[derive(Clone, Debug)]
struct Cause {
    name: String,
    message: String,
    trace: String,
    notes: Vec<String>,
    kind: Kind,
}

/// A callback error shared across replay, diagnostic and recovery boundaries.
/// Return it through the workflow's normal anyhow error channel.
#[derive(Clone, Debug)]
#[must_use]
pub struct Exception(Arc<Cause>);

impl fmt::Display for Exception {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }
}
impl std::error::Error for Exception {}

impl Exception {
    fn new(name: &str, message: &str, trace: &str, kind: Kind) -> Self {
        Self(Arc::new(Cause {
            name: name.into(),
            message: message.into(),
            trace: trace.into(),
            notes: Vec::new(),
            kind,
        }))
    }

    /// An Exception subclass with a qualified type and traceback from the host.
    pub fn ordinary(name: &str, message: &str, trace: &str) -> Self {
        Self::new(name, message, trace, Kind::Ordinary)
    }
    /// A BaseException outside the ordinary and control hierarchies.
    pub fn unexpected(name: &str, message: &str, trace: &str) -> Self {
        Self::new(name, message, trace, Kind::Unexpected)
    }
    /// A cancellation, shutdown, interrupt or generator close.
    pub fn signal(signal: Signal, message: &str) -> Self {
        let name = match signal {
            Signal::Cancel => "asyncio.exceptions.CancelledError",
            Signal::Close => "builtins.GeneratorExit",
            Signal::Exit => "builtins.SystemExit",
            Signal::Interrupt => "builtins.KeyboardInterrupt",
        };
        Self::new(name, message, "", Kind::Signal(signal))
    }
    /// Select ExceptionGroup only when all members are ordinary exceptions.
    pub fn group(message: &str, members: Vec<Self>) -> Self {
        let ordinary = members.iter().all(Self::is_ordinary);
        let control = members.iter().any(Self::is_control);
        let name = if ordinary {
            "builtins.ExceptionGroup"
        } else {
            "builtins.BaseExceptionGroup"
        };
        let count = members.len();
        let plural = if count == 1 { "" } else { "s" };
        Self::new(
            name,
            &format!("{message} ({count} sub-exception{plural})"),
            "",
            Kind::Group {
                children: members,
                ordinary,
                control,
            },
        )
    }
    /// Supply host frame text (as returned by traceback.format_tb), without
    /// the exception header, message or notes.
    pub fn with_traceback(mut self, frames: &str) -> Self {
        frames.clone_into(&mut Arc::make_mut(&mut self.0).trace);
        self
    }
    /// Keep notes separate from frames so groups can print them after the message.
    pub fn with_note(mut self, note: &str) -> Self {
        Arc::make_mut(&mut self.0).notes.push(note.to_owned());
        self
    }
    /// Check whether two handles represent the same callback exception.
    #[must_use]
    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn is_ordinary(&self) -> bool {
        match &self.0.kind {
            Kind::Ordinary => true,
            Kind::Group { ordinary, .. } => *ordinary,
            _ => false,
        }
    }
    /// Check the full tree for a control signal.
    #[must_use]
    pub fn is_control(&self) -> bool {
        match &self.0.kind {
            Kind::Signal(_) => true,
            Kind::Group { control, .. } => *control,
            _ => false,
        }
    }
    // Return whether the last child already printed the closing frame.
    fn render_group_member(&self, depth: usize, trace: &mut String) -> bool {
        const WIDTH: usize = 15;
        const DEPTH: usize = 10;
        let cause = &self.0;
        let group = matches!(cause.kind, Kind::Group { .. });
        let indent = "  ".repeat(depth);
        if group && depth > DEPTH {
            let _ = writeln!(trace, "{indent}| ... (max_group_depth is {DEPTH})");
            return false;
        }
        if !cause.trace.is_empty() {
            let margin = if depth == 1 { '+' } else { '|' };
            let label = if group { "Exception Group " } else { "" };
            let _ = writeln!(
                trace,
                "{indent}{margin} {label}Traceback (most recent call last):"
            );
            for line in cause.trace.lines() {
                let _ = writeln!(trace, "{indent}| {line}");
            }
        }
        let name = cause.name.strip_prefix("builtins.").unwrap_or(&cause.name);
        let separator = if cause.message.is_empty() { "" } else { ": " };
        let _ = write!(trace, "{indent}| {name}{separator}");
        for (index, line) in cause.message.split('\n').enumerate() {
            if index > 0 {
                let _ = write!(trace, "{indent}| ");
            }
            let _ = writeln!(trace, "{line}");
        }
        for note in &cause.notes {
            for line in note.split('\n') {
                let _ = writeln!(trace, "{indent}| {line}");
            }
        }
        let Kind::Group { children, .. } = &cause.kind else {
            return false;
        };
        let mut closed = false;
        for (index, child) in children.iter().take(WIDTH).enumerate() {
            let branch = if index == 0 { "+-" } else { "  " };
            let _ = writeln!(
                trace,
                "{indent}{branch}+---------------- {} ----------------",
                index + 1
            );
            closed = child.render_group_member(depth + 1, trace);
        }
        if children.len() > WIDTH {
            let left = children.len() - WIDTH;
            let plural = if left == 1 { "" } else { "s" };
            let _ = writeln!(trace, "{indent}  +---------------- ... ----------------");
            let _ = writeln!(trace, "{indent}  | and {left} more exception{plural}");
            closed = false;
        }
        if !closed && !children.is_empty() {
            let _ = writeln!(trace, "{indent}  +------------------------------------");
        }
        !children.is_empty()
    }
    /// Capture diagnostics. Only ordinary exceptions may reach the properties provider.
    pub fn details_with(
        &self,
        provider: impl FnOnce(&Self) -> Result<Value>,
    ) -> TaskFailureDetails {
        let mut details = TaskFailureDetails::default();
        if self.is_ordinary() {
            let mut properties = provider(self);
            if !matches!(properties, Ok(Value::Null)) {
                let error = Error::new(self.clone());
                details = TaskFailureDetails::from_error_with_properties(
                    &error,
                    |_| std::mem::replace(&mut properties, Ok(Value::Null)),
                    |warning| eprintln!("{warning}"),
                );
            }
        }
        let mut trace = String::new();
        if matches!(self.0.kind, Kind::Group { .. }) {
            self.render_group_member(1, &mut trace);
        } else {
            trace.clone_from(&self.0.trace);
            for note in &self.0.notes {
                if !trace.is_empty() {
                    trace.push('\n');
                }
                trace.push_str(note);
            }
            if trace.is_empty() {
                let _ = writeln!(trace, "{}: {}", self.0.name, self.0.message);
            }
        }
        details.error_type.clone_from(&self.0.name);
        details.error_message.clone_from(&self.0.message);
        details.stack_trace = Some(trace);
        details
    }
    fn details(&self) -> TaskFailureDetails {
        self.details_with(|_| Ok(Value::Null))
    }
}

// Keep the original exception until replay has validated the history. Replay
// would otherwise flatten an application error into a generic failure message.
struct Capture<'a, W> {
    workflow: &'a W,
    properties: &'a dyn Fn(&Exception) -> Result<Value>,
    raised: RefCell<Option<Error>>,
}
impl<W: Workflow> Workflow for Capture<'_, W> {
    const NAME: &'static str = W::NAME;
    const VERSION: &'static str = W::VERSION;
    const ACTIVITIES: &'static [&'static str] = W::ACTIVITIES;
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        self.workflow.run(ctx, input).map_err(|error| {
            let Some(exception) = error.downcast_ref::<Exception>() else {
                return error;
            };
            let details = exception.details_with(self.properties);
            self.raised.replace(Some(error));
            OperationFailure(details).into()
        })
    }
    fn on_retry(&self, metric: RetryMetric) {
        self.workflow.on_retry(metric);
    }
    fn activity(&self, instance: &str, id: i32, name: &str, input: Value) -> Result<Value> {
        self.workflow.activity(instance, id, name, input)
    }
}

// The local registration runs inside EntityTurn's replay. Apply its limits
// before EntityTurn finalizes pending releases, including busy lock members.
// Each synchronous replay owns its slot, even when a callback nests a replay.
tokio::task_local! {
    static LOCAL_LIMITS: Cell<Option<(usize,usize)>>;
}

pub(crate) fn set_local_limits(limits: (usize, usize)) {
    LOCAL_LIMITS.with(|slot| slot.set(Some(limits)));
}

fn local_snapshot(response: OrchestratorResponse) -> Result<OrchestratorResponse> {
    let Some((threshold, maximum)) = LOCAL_LIMITS.with(Cell::take) else {
        return Ok(response);
    };
    let store = crate::payload::MemoryStore::new(maximum);
    let codec = crate::payload::PayloadCodec::new(Some(&store), threshold, maximum)?;
    let mut response = crate::payload_failures::externalize(response, Vec::new(), &codec)?;
    // LocalHub consumes inline values and retains no store across turns.
    codec.hydrate(&mut response)?;
    Ok(response)
}

/// Replay an inline delivery and close its generator even when replay failed.
/// The close callback runs once after the turn and before any settlement RPC.
///
/// # Errors
/// Propagates control signals and invalid histories to [dispatch] for abandonment.
pub fn replay(
    workflow: &impl Workflow,
    request: OrchestratorRequest,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &Error),
) -> Result<OrchestratorResponse> {
    LOCAL_LIMITS.sync_scope(Cell::new(None), || {
        replay_with_snapshot(workflow, request, local_snapshot, close, log)
    })
}

pub(crate) fn replay_with_snapshot(
    workflow: &impl Workflow,
    request: OrchestratorRequest,
    snapshot: impl FnOnce(OrchestratorResponse) -> Result<OrchestratorResponse>,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &Error),
) -> Result<OrchestratorResponse> {
    replay_with_properties(workflow, request, snapshot, close, log, &|_| {
        Ok(Value::Null)
    })
}

pub(crate) fn replay_with_properties(
    workflow: &impl Workflow,
    request: OrchestratorRequest,
    snapshot: impl FnOnce(OrchestratorResponse) -> Result<OrchestratorResponse>,
    close: impl FnOnce() -> Result<()>,
    log: &mut dyn FnMut(&str, &Error),
    properties: &dyn Fn(&Exception) -> Result<Value>,
) -> Result<OrchestratorResponse> {
    let capture = Capture {
        properties,
        workflow,
        raised: RefCell::default(),
    };
    let result = PythonExecutor::default().execute(&capture, request);
    let mut raised = capture.raised.into_inner();
    // Replay represents callback errors as failed actions. A control signal
    // instead abandons the delivery, so never publish that synthetic failure.
    let control = raised.take_if(|error| {
        error
            .downcast_ref::<Exception>()
            .is_some_and(Exception::is_control)
    });
    let result = match control {
        Some(error) => Err(error),
        None => result.and_then(snapshot),
    };
    let cleanup = close();
    if let Err(error) = &cleanup {
        log("generator teardown failed", error);
    }
    if let Some(error) = raised
        && propagate(&error)
    {
        log("orchestrator exited unexpectedly", &error);
    }
    let mut response = result?;
    let Err(error) = cleanup else {
        return Ok(response);
    };
    let Some(exception) = error.downcast_ref::<Exception>() else {
        return Ok(response);
    };
    if exception.is_ordinary()
        || matches!(
            exception.0.kind,
            Kind::Signal(Signal::Cancel | Signal::Close)
        )
    {
        return Ok(response);
    }
    if exception.is_control() {
        return Err(error);
    }
    if response.actions.iter().any(|action| {
        matches!(&action.orchestrator_action_type, Some(Action::CompleteOrchestration(end))
            if end.orchestration_status == i32::from(OrchestrationStatus::Failed))
    }) {
        return Ok(response);
    }
    let id = response
        .actions
        .iter()
        .map(|a| a.id)
        .max()
        .unwrap_or(-1)
        .checked_add(1)
        .ok_or_else(|| anyhow::anyhow!("failure action ID overflow"))?;
    response.custom_status = None;
    response.actions = vec![OrchestratorAction {
        id,
        orchestrator_action_type: Some(Action::CompleteOrchestration(
            CompleteOrchestrationAction {
                orchestration_status: OrchestrationStatus::Failed.into(),
                failure_details: Some(exception.details()),
                ..Default::default()
            },
        )),
    }];
    Ok(response)
}

/// The two mutually exclusive scheduler operations on an orchestration lease.
pub trait Settlement {
    /// Commit a prepared decision.
    ///
    /// # Errors
    /// A failed acknowledgement leaves the outcome unknown.
    fn complete(&mut self, response: OrchestratorResponse) -> impl Future<Output = Result<()>>;
    /// Release the delivery for reprocessing.
    ///
    /// # Errors
    /// A failed acknowledgement leaves the outcome unknown.
    fn abandon(
        &mut self,
        request: AbandonOrchestrationTaskRequest,
    ) -> impl Future<Output = Result<()>>;
}

impl Settlement for Client {
    async fn complete(&mut self, response: OrchestratorResponse) -> Result<()> {
        let request = self.request(response).await?;
        self.rpc.complete_orchestrator_task(request).await?;
        Ok(())
    }
    async fn abandon(&mut self, request: AbandonOrchestrationTaskRequest) -> Result<()> {
        let request = self.request(request).await?;
        self.rpc
            .abandon_task_orchestrator_work_item(request)
            .await?;
        Ok(())
    }
}

fn propagate(error: &Error) -> bool {
    error
        .downcast_ref::<Exception>()
        .is_some_and(|e| !e.is_ordinary())
}

/// Settle one inline orchestration work item. Preparation returns a decision
/// or None for explicit abandonment. An uncertain RPC invokes reset exactly
/// once. The owner must discard that stream even if reset reports an error.
/// Ordinary failures are reported to the diagnostic callback.
///
/// # Errors
/// Rejects non-orchestration items. Returns the first nonordinary exception
/// across preparation, settlement and reset after all required recovery.
pub async fn dispatch(
    sink: &mut impl Settlement,
    item: WorkItem,
    prepare: impl FnOnce(
        OrchestratorRequest,
        &mut dyn FnMut(&str, &Error),
    ) -> Result<Option<OrchestratorResponse>>,
    reset: impl FnOnce() -> Result<()>,
    mut log: impl FnMut(&str, &Error),
) -> Result<()> {
    let Some(Request::OrchestratorRequest(request)) = item.request else {
        bail!("expected orchestration delivery")
    };
    let completion_token = item.completion_token;
    let mut pending = None;
    let decision = match prepare(request, &mut log) {
        Ok(decision) => decision,
        Err(error) => {
            log("orchestration preparation failed", &error);
            pending = Some(error);
            None
        }
    };
    let outcome = if let Some(mut response) = decision {
        response.completion_token = completion_token;
        sink.complete(response).await
    } else {
        sink.abandon(AbandonOrchestrationTaskRequest { completion_token })
            .await
    };
    if let Err(error) = outcome {
        log(
            "resetting orchestration stream after uncertain outcome",
            &error,
        );
        if !pending.as_ref().is_some_and(propagate) {
            pending = Some(error);
        }
        if let Err(error) = reset() {
            log("orchestration stream reset failed", &error);
            if !pending.as_ref().is_some_and(propagate) {
                pending = Some(error);
            }
        }
    }
    match pending.filter(propagate) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
