//! Replay the unversioned Go history export system orchestrations.
//!
//! Adapted from Microsoft durabletask-go/exporthistory/{orchestrations,activities}.go.
//! A worker dispatches complete histories to [replay_turn]. The listing activity
//! uses [list_terminal_instances] with a caller-supplied management client.
//! Archive writes run separately under the `ExportInstanceHistoryActivity` name.
//! Only committed entity state survives continuation. No storage I/O occurs in replay.

use super::{
    ExportFormatKind, ExportJobStatus, ExportMode, ExportWorker, GO_ZERO, invalid,
    snapshot::{self, ExportConfigSnapshot, GoExportConfiguration},
    validate_destination,
};
use crate::{
    EntityId, InstanceIdQuery,
    entity_locks::{EntityLocks, LockEvent},
    rollover::{ContinueAsNew, RolloverProtocol},
    wire::{
        CompleteOrchestrationAction, CreateTimerAction, ExecutionStartedEvent, HistoryEvent,
        ListInstanceIdsResponse, OrchestrationStatus, OrchestratorAction, OrchestratorRequest,
        OrchestratorResponse, ScheduleTaskAction, TaskFailureDetails,
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
    },
    worker_options::equal,
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt::Write as _};

const LIST: &str = "ListTerminalInstancesActivity";
const EXPORT: &str = "ExportInstanceHistoryActivity";
const CYCLES: u32 = 5;
const ACTIVITY_DELAYS: [i64; 2] = [15, 30];
const PAGE_DELAYS: [i64; 2] = [60, 120];
const IDLE_SECONDS: i64 = 60;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Listing {
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_from: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_to: Option<DateTime<Utc>>,
    runtime_status: Option<Vec<i32>>,
    max_instances_per_batch: Option<i32>,
    last_instance_key: Option<String>,
}

fn bound(t: DateTime<Utc>) -> Result<Timestamp> {
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&t.timestamp())
            && t.timestamp_subsec_nanos() < 1_000_000_000,
        "invalid completion timestamp"
    );
    Ok(Timestamp {
        seconds: t.timestamp(),
        nanos: i32::try_from(t.timestamp_subsec_nanos())?,
    })
}

fn query(input: &Value) -> Result<InstanceIdQuery> {
    ensure!(input.is_object(), "expected a terminal instance query");
    let request = Listing::deserialize(input)?;
    let statuses = request
        .runtime_status
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| vec![1, 3, 5]);
    let mut runtime_status = Vec::with_capacity(statuses.len());
    for code in statuses {
        match OrchestrationStatus::try_from(code) {
            Ok(
                status @ (OrchestrationStatus::Completed
                | OrchestrationStatus::Failed
                | OrchestrationStatus::Terminated),
            ) => runtime_status.push(status),
            _ => return Err(invalid("", "expected terminal statuses only").into()),
        }
    }
    let page_size = request
        .max_instances_per_batch
        .filter(|&n| n > 0)
        .unwrap_or(100);
    ensure!(page_size <= 1000, "export page size exceeds 1000");
    let from = request.completed_time_from.filter(|&t| t != GO_ZERO);
    let to = request.completed_time_to.filter(|&t| t != GO_ZERO);
    ensure!(
        from.zip(to).is_none_or(|(first, last)| first <= last),
        "reversed export completion window"
    );
    Ok(InstanceIdQuery {
        runtime_status,
        completed_time_from: from.map(bound).transpose()?,
        completed_time_to: to.map(bound).transpose()?,
        page_size,
        continuation_token: request.last_instance_key.filter(|s| !s.is_empty()),
    })
}

fn validate_page(q: &InstanceIdQuery, ids: &[String], key: Option<&str>) -> Result<()> {
    ensure!(
        ids.len() <= usize::try_from(q.page_size)?,
        "export page exceeds the requested size"
    );
    ensure!(
        ids.iter().all(|id| !id.is_empty()),
        "empty export instance ID"
    );
    if let Some(next) = key {
        ensure!(
            !next.is_empty() && Some(next) != q.continuation_token.as_deref(),
            "export checkpoint did not advance"
        );
    }
    Ok(())
}

/// Run one Go `ListTerminalInstancesActivity` using a supplied history source.
/// An empty final page omits the checkpoint. Keep the previous opaque cursor.
///
/// # Examples
///
/// ```no_run
/// # async fn list(client: &mut durabletask::Client, input: serde_json::Value) -> anyhow::Result<serde_json::Value> {
/// use durabletask::export_client::orchestration::list_terminal_instances;
/// list_terminal_instances(input, async |q| client.list_instance_ids(q).await).await
/// # }
/// ```
///
/// # Errors
/// Rejects malformed filters, nonterminal statuses, excessive pages, empty IDs
/// and nonadvancing cursors. Retains the source error if the query fails.
pub async fn list_terminal_instances(
    input: Value,
    source: impl AsyncFnOnce(&InstanceIdQuery) -> Result<ListInstanceIdsResponse>,
) -> Result<Value> {
    let q = query(&input)?;
    let response = source(&q)
        .await
        .context("failed to list terminal orchestration instances")?;
    let key = response.last_instance_key.filter(|k| !k.is_empty());
    validate_page(&q, &response.instance_ids, key.as_deref())?;
    let mut page = json!({"InstanceIds":response.instance_ids});
    if let Some(next) = key {
        page["NextCheckpoint"] = json!({"LastInstanceKey":next});
    }
    Ok(page)
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Run {
    job_entity_id: EntityId,
    #[serde(default)]
    run_token: String,
    #[serde(default)]
    processed_cycles: u32,
    #[serde(default)]
    continued_execution: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Operation {
    entity_id: EntityId,
    #[serde(default)]
    operation_name: String,
    input: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Page {
    instance_ids: Option<Vec<String>>,
    next_checkpoint: Option<Cursor>,
}

#[derive(Deserialize)]
struct Cursor {
    #[serde(rename = "LastInstanceKey")]
    key: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Outcome {
    instance_id: Option<String>,
    success: bool,
    skip_reason: Option<String>,
    error: Option<String>,
}

struct Settings {
    listing: Value,
    filter: InstanceIdQuery,
    destination: Value,
    format: Value,
    parallel: usize,
    mode: ExportMode,
}

fn instant(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

impl Settings {
    fn read(job: &str, config: GoExportConfiguration, key: Option<String>) -> Result<Self> {
        let mode = config.mode.context("unassigned export mode")?;
        let filter = config.filter.context("missing export filter")?;
        let start = filter
            .completed_time_from
            .context("missing completion start")?;
        let end = filter.completed_time_to.filter(|&t| t != GO_ZERO);
        ensure!(
            start != GO_ZERO
                && match mode {
                    ExportMode::Batch => end.is_some_and(|to| to > start),
                    ExportMode::Continuous => end.is_none(),
                },
            "invalid persisted export window"
        );
        let mut listing = json!({
            "CompletedTimeFrom":instant(start),"CompletedTimeTo":end.map(instant),
            "MaxInstancesPerBatch":config.max_instances_per_batch.unwrap_or(0)
        });
        if let Some(statuses) = filter.runtime_status.filter(|s| !s.is_empty()) {
            listing["RuntimeStatus"] = json!(statuses);
        }
        if let Some(key) = key.filter(|k| !k.is_empty()) {
            listing["LastInstanceKey"] = key.into();
        }
        let destination = config.destination.context("missing export destination")?;
        let container = destination.container.context("missing container")?;
        let prefix = destination.prefix.unwrap_or_default();
        validate_destination(job, &container, &prefix)?;
        let mut destination = json!({"Container":container});
        if !prefix.is_empty() {
            destination["Prefix"] = prefix.into();
        }
        let format = config.format.context("missing export format")?;
        let kind = match format.kind.unwrap_or_default() {
            ExportFormatKind::Json => "Json",
            ExportFormatKind::JsonlGzip => "Jsonl",
        };
        let format = json!({"Kind":kind,"SchemaVersion":format.schema_version.unwrap_or_default()});
        Ok(Self {
            filter: query(&listing)?,
            listing,
            destination,
            format,
            mode,
            parallel: usize::try_from(
                config.max_parallel_exports.filter(|&v| v > 0).unwrap_or(32),
            )?,
        })
    }
}

#[derive(Default)]
struct Batch {
    ids: Vec<String>,
    next_key: Option<String>,
    scanned: usize,
    exported: usize,
    next_slot: usize,
    round: usize,
    // Keep input order even if the service delivers results out of order.
    failed: BTreeMap<usize, String>,
}

enum AfterCommit {
    More,
    Drained,
    Failed(String),
}

enum EntityStep {
    Forward { delete: bool },
    Read,
    Commit(AfterCommit),
    Finish,
    Report(Box<TaskFailureDetails>),
}

struct Call {
    request_id: String,
    recorded: bool,
    step: EntityStep,
}

#[derive(Clone, Copy)]
enum Activity {
    List,
    Write(usize),
}

#[derive(Clone, Copy)]
enum Resume {
    Activity(Activity, usize),
    Page,
    Idle,
}

struct Pending {
    action: Action,
    recorded: bool,
    resume: Resume,
}

struct Driver<'a> {
    start: &'a ExecutionStartedEvent,
    run: Run,
    locks: EntityLocks,
    clock: Timestamp,
    next: i32,
    call: Option<Call>,
    pending: BTreeMap<i32, Pending>,
    settings: Option<Settings>,
    batch: Batch,
    completion: Option<OrchestratorAction>,
}

fn failure(message: impl Into<String>) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "ExportJobOrchestrationError".into(),
        error_message: message.into(),
        ..Default::default()
    }
}

fn validation(id: &str, message: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "ExportJobClientValidationException".into(),
        error_message: format!("validation failed for export job {id:?}: {message}"),
        properties: [
            ("jobId".into(), id.to_owned().into()),
            ("message".into(), message.to_owned().into()),
        ]
        .into(),
        ..Default::default()
    }
}

fn clock(record: &HistoryEvent) -> Result<Timestamp> {
    let time = record
        .timestamp
        .context("missing export orchestration clock")?;
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
            && (0..1_000_000_000).contains(&time.nanos),
        "invalid export orchestration clock"
    );
    Ok(time)
}

/// Decide one inline-history turn of `ExportJobOrchestrator` or
/// `ExecuteExportJobOperationOrchestrator` for an entity-enabled hub.
///
/// Pass the worker completion token through unchanged. Feed the resulting actions
/// back through normal scheduler settlement. Replaying a committed send only
/// waits for its reply. This function makes no calls to the scheduler.
///
/// A suspended workflow returns no actions until it resumes. Deleting a job
/// terminates its driver. Termination replaces any other decision of the turn.
///
/// # Errors
/// Returns an error for unsupported versions or history shapes, missing entity
/// support, invalid clocks, malformed requests and mismatched markers or replies.
/// Job failures are represented by orchestration actions.
pub fn replay_turn(
    request: &OrchestratorRequest,
    completion_token: String,
) -> Result<OrchestratorResponse> {
    let locks = EntityLocks::new(request)?;
    let mut records = request.past_events.iter().chain(&request.new_events);
    let mut now = None;
    let start = loop {
        let record = records.next().context("missing export execution start")?;
        match record.event_type.as_ref() {
            Some(Event::OrchestratorStarted(_)) => now = Some(clock(record)?),
            Some(Event::ExecutionStarted(start)) => break start,
            _ => bail!("expected an export execution start"),
        }
    };
    ensure!(
        start.version.as_deref().unwrap_or_default().is_empty(),
        "versioned export system orchestration"
    );
    let input = start
        .input
        .as_deref()
        .context("missing export orchestration input")?;
    ensure!(
        input.trim_start().starts_with('{'),
        "expected an export request object"
    );
    let (run, operation) = match start.name.as_str() {
        "ExportJobOrchestrator" => (serde_json::from_str::<Run>(input)?, None),
        "ExecuteExportJobOperationOrchestrator" => {
            let op: Operation = serde_json::from_str(input)?;
            (
                Run {
                    job_entity_id: op.entity_id,
                    processed_cycles: 0,
                    continued_execution: false,
                    run_token: String::new(),
                },
                Some((op.operation_name, op.input)),
            )
        }
        _ => bail!("unknown export orchestration"),
    };
    let mut driver = Driver {
        start,
        run,
        locks,
        clock: now.context("no export orchestration clock")?,
        next: 0,
        call: None,
        pending: BTreeMap::new(),
        settings: None,
        batch: Batch::default(),
        completion: None,
    };
    let target = &driver.run.job_entity_id;
    if target.name() != ExportWorker::Go.entity()
        || target.key().trim().is_empty()
        || target.key().contains('@')
    {
        driver.finish(
            None,
            Some(validation(target.key(), "invalid export entity")),
        )?;
    } else if let Some((name, input)) = operation {
        if name.is_empty() {
            driver.finish(
                None,
                Some(validation(target.key(), "operation name is required")),
            )?;
        } else {
            driver.call(
                &name,
                input,
                EntityStep::Forward {
                    delete: name.eq_ignore_ascii_case("Delete"),
                },
            )?;
        }
    } else {
        driver.cycle()?;
    }
    let mut held: Option<Vec<&HistoryEvent>> = None;
    for record in records {
        match (&record.event_type, &mut held) {
            (Some(Event::ExecutionTerminated(end)), _) => {
                held = None;
                driver.terminate(end.input.clone())?;
                break;
            }
            (Some(Event::ExecutionSuspended(_)), _) => {
                held.get_or_insert_default();
            }
            (Some(Event::ExecutionResumed(_)), _) => {
                for record in held.take().unwrap_or_default() {
                    driver.observe(record)?;
                }
            }
            (_, Some(held)) => held.push(record),
            (_, None) => driver.observe(record)?,
        }
    }
    if held.is_some() {
        // The next turn recreates every unrecorded action after the resume.
        return Ok(OrchestratorResponse {
            instance_id: request.instance_id.clone(),
            completion_token,
            orchestration_trace_context: request.orchestration_trace_context.clone(),
            ..Default::default()
        });
    }
    let mut actions = driver.locks.into_actions(driver.next, None)?;
    for (id, pending) in driver.pending {
        if !pending.recorded {
            actions.push(OrchestratorAction {
                id,
                orchestrator_action_type: Some(pending.action),
            });
        }
    }
    actions.extend(driver.completion);
    Ok(OrchestratorResponse {
        instance_id: request.instance_id.clone(),
        completion_token,
        actions,
        orchestration_trace_context: request.orchestration_trace_context.clone(),
        ..Default::default()
    })
}

impl Driver<'_> {
    fn observe(&mut self, record: &HistoryEvent) -> Result<()> {
        let event = record
            .event_type
            .as_ref()
            .context("unknown export history event")?;
        let id = record.event_id;
        match event {
            Event::OrchestratorStarted(_) => self.clock = clock(record)?,
            // No export workflow waits for an external event.
            Event::OrchestratorCompleted(_) | Event::EventRaised(_) => {}
            Event::EntityOperationCalled(_) => {
                ensure!(
                    self.locks.observe(id, event, &mut self.next)? == LockEvent::Consumed,
                    "unexpected entity call"
                );
                let call = self.call.as_mut().context("no pending entity request")?;
                ensure!(!call.recorded, "duplicate export entity call");
                call.recorded = true;
            }
            Event::EntityOperationCompleted(e) => {
                self.entity_result(&e.request_id, e.output.as_deref(), None)?;
            }
            Event::EntityOperationFailed(e) => {
                self.entity_result(
                    &e.request_id,
                    None,
                    Some(
                        e.failure_details
                            .as_ref()
                            .context("missing entity failure")?,
                    ),
                )?;
            }
            Event::TaskScheduled(_) | Event::TimerCreated(_) => {
                let pending = self
                    .pending
                    .get_mut(&id)
                    .context("unexpected export schedule")?;
                ensure!(!pending.recorded, "duplicate export schedule");
                let expected = match (&pending.action, event) {
                    (Action::ScheduleTask(a), Event::TaskScheduled(t)) => {
                        equal(&a.name, &t.name)
                            && t.version.as_deref().unwrap_or_default().is_empty()
                    }
                    // Go recomputes deadlines and never reads the recorded ones.
                    (Action::CreateTimer(_), Event::TimerCreated(_)) => true,
                    _ => false,
                };
                ensure!(expected, "changed export action {id}");
                pending.recorded = true;
            }
            Event::TimerFired(t) => {
                let p = self.take(t.timer_id)?;
                ensure!(
                    matches!(p.action, Action::CreateTimer(_)),
                    "unexpected export timer result"
                );
                match p.resume {
                    Resume::Activity(activity, attempt) => self.schedule(activity, attempt)?,
                    Resume::Page => self.window()?,
                    Resume::Idle => self.cycle()?,
                }
            }
            Event::TaskCompleted(t) => {
                self.task_result(t.task_scheduled_id, t.result.as_deref(), None)?
            }
            Event::TaskFailed(t) => self.task_result(
                t.task_scheduled_id,
                None,
                Some(
                    t.failure_details
                        .as_ref()
                        .context("missing activity failure")?,
                ),
            )?,
            _ => bail!("unsupported export history event {id}"),
        }
        Ok(())
    }

    fn take(&mut self, id: i32) -> Result<Pending> {
        let pending = self
            .pending
            .remove(&id)
            .context("unexpected export result")?;
        ensure!(pending.recorded, "export result without a schedule");
        Ok(pending)
    }

    fn finish(&mut self, result: Option<String>, error: Option<TaskFailureDetails>) -> Result<()> {
        ensure!(
            self.call.is_none() && self.pending.is_empty() && self.completion.is_none(),
            "unexpected export completion"
        );
        let status = if error.is_some() {
            OrchestrationStatus::Failed
        } else {
            OrchestrationStatus::Completed
        };
        let end = CompleteOrchestrationAction {
            orchestration_status: status.into(),
            result,
            failure_details: error,
            ..Default::default()
        };
        self.completion = Some(OrchestratorAction {
            id: self.next,
            orchestrator_action_type: Some(Action::CompleteOrchestration(end)),
        });
        Ok(())
    }

    /// Replace any decision of this turn. Uncommitted sends stay, as in Go.
    fn terminate(&mut self, result: Option<String>) -> Result<()> {
        let id = self
            .next
            .checked_add(i32::from(self.completion.is_some()))
            .context("export action overflow")?;
        self.completion = Some(OrchestratorAction {
            id,
            orchestrator_action_type: Some(Action::CompleteOrchestration(
                CompleteOrchestrationAction {
                    orchestration_status: OrchestrationStatus::Terminated.into(),
                    result,
                    ..Default::default()
                },
            )),
        });
        Ok(())
    }

    fn call(&mut self, operation: &str, input: Option<Value>, step: EntityStep) -> Result<()> {
        ensure!(
            self.call.is_none() && self.pending.is_empty(),
            "unfinished export work before entity call"
        );
        let request_id = self.locks.call(
            &self.run.job_entity_id,
            operation,
            input.map(|v| v.to_string()),
            self.clock,
            &mut self.next,
        )?;
        self.call = Some(Call {
            request_id,
            recorded: false,
            step,
        });
        Ok(())
    }

    fn report(&mut self, cause: TaskFailureDetails) -> Result<()> {
        // Never try to mutate an entity without a generation fence.
        if self.run.run_token.is_empty() {
            return self.finish(None, Some(cause));
        }
        let input = json!({"RunToken":self.run.run_token,"Error":cause.error_message});
        self.call(
            "MarkAsFailed",
            Some(input),
            EntityStep::Report(Box::new(cause)),
        )
    }

    fn entity_result(
        &mut self,
        id: &str,
        output: Option<&str>,
        error: Option<&TaskFailureDetails>,
    ) -> Result<()> {
        let call = self.call.take().context("unexpected export entity reply")?;
        ensure!(
            call.recorded && call.request_id == id,
            "unmatched export entity reply"
        );
        self.locks.finish_call(id);
        match (call.step, error) {
            (EntityStep::Report(cause), _) => self.finish(None, Some(*cause)),
            (EntityStep::Forward { .. }, Some(err)) => self.finish(None, Some(err.clone())),
            (EntityStep::Forward { delete }, None) => {
                if delete {
                    let _: String =
                        serde_json::from_str(output.context("missing export delete result")?)
                            .context("expected an export driver ID")?;
                }
                self.finish(output.map(str::to_owned), None)
            }
            (_, Some(err)) => self.report(err.clone()),
            (EntityStep::Read, None) => self.read(output),
            (EntityStep::Finish, None) => self.finish(None, None),
            (EntityStep::Commit(AfterCommit::More), None) => self.cycle(),
            (EntityStep::Commit(AfterCommit::Drained), None) => self.drained(),
            (EntityStep::Commit(AfterCommit::Failed(message)), None) => {
                self.report(failure(message))
            }
        }
    }

    fn cycle(&mut self) -> Result<()> {
        if self.run.processed_cycles >= CYCLES {
            let next = ContinueAsNew {
                input: Some(json!({
                    "JobEntityId":self.run.job_entity_id,"RunToken":self.run.run_token,
                    "ProcessedCycles":0,"ContinuedExecution":true,
                })),
                new_version: Some(String::new()),
                keep_events: false,
            };
            self.completion =
                Some(next.into_action(self.next, RolloverProtocol::Go, &self.start.tags, [])?);
            return Ok(());
        }
        self.run.processed_cycles += 1;
        self.settings = None;
        self.batch = Batch::default();
        self.call("Get", None, EntityStep::Read)
    }

    fn read(&mut self, output: Option<&str>) -> Result<()> {
        let state = output.filter(|v| !v.is_empty() && v.trim() != "null");
        let id = self.run.job_entity_id.key();
        let job = state.map(|raw| snapshot::go_state(id, raw)).transpose()?;
        let Some(job) = job.filter(|j| j.config.is_some()) else {
            return if self.run.processed_cycles == 1 && !self.run.continued_execution {
                self.report(failure(format!(
                    "export job {id:?} not found or has no configuration"
                )))
            } else {
                self.finish(None, None)
            };
        };
        // The public snapshot deliberately hides the generation token.
        #[derive(Deserialize)]
        struct Generation {
            #[serde(rename = "RunToken")]
            token: Option<String>,
        }
        let generation: Generation = serde_json::from_str(state.context("missing job state")?)?;
        if self.run.run_token.is_empty()
            || generation.token.as_deref() != Some(self.run.run_token.as_str())
            || job.status != ExportJobStatus::Active
        {
            return self.finish(None, None);
        }
        let Some(ExportConfigSnapshot::Go(config)) = job.config else {
            bail!("expected Go export configuration")
        };
        let key = job.checkpoint.and_then(|c| c.last_instance_key);
        match Settings::read(id, config, key) {
            Ok(settings) => self.settings = Some(settings),
            Err(err) => return self.report(failure(err.to_string())),
        }
        self.schedule(Activity::List, 0)
    }

    fn settings(&self) -> Result<&Settings> {
        self.settings
            .as_ref()
            .context("missing active export configuration")
    }

    fn enqueue(&mut self, action: Action, resume: Resume) -> Result<()> {
        let id = self.next;
        self.next = self.next.checked_add(1).context("export action overflow")?;
        self.pending.insert(
            id,
            Pending {
                action,
                recorded: false,
                resume,
            },
        );
        Ok(())
    }

    fn schedule(&mut self, activity: Activity, attempt: usize) -> Result<()> {
        let settings = self.settings()?;
        let (name, input) =
            match activity {
                Activity::List => (LIST, settings.listing.to_string()),
                Activity::Write(index) => {
                    let id = self.batch.ids.get(index).context("unknown export slot")?;
                    (EXPORT,json!({
                    "InstanceId":id,"Destination":settings.destination,"Format":settings.format
                }).to_string())
                }
            };
        self.enqueue(
            Action::ScheduleTask(ScheduleTaskAction {
                name: name.into(),
                version: Some(String::new()),
                input: Some(input),
                ..Default::default()
            }),
            Resume::Activity(activity, attempt),
        )
    }

    fn timer(&mut self, seconds: i64, resume: Resume) -> Result<()> {
        let seconds = self
            .clock
            .seconds
            .checked_add(seconds)
            .filter(|&s| s <= 253_402_300_799)
            .context("invalid export timer deadline")?;
        let fire_at = Some(Timestamp {
            seconds,
            nanos: self.clock.nanos,
        });
        self.enqueue(Action::CreateTimer(CreateTimerAction { fire_at }), resume)
    }

    fn task_result(
        &mut self,
        id: i32,
        output: Option<&str>,
        error: Option<&TaskFailureDetails>,
    ) -> Result<()> {
        let pending = self.take(id)?;
        let (Action::ScheduleTask(_), Resume::Activity(activity, attempt)) =
            (pending.action, pending.resume)
        else {
            bail!("unexpected export activity result")
        };
        if let Some(err) = error {
            if !err.is_non_retriable
                && let Some(&delay) = ACTIVITY_DELAYS.get(attempt)
            {
                return self.timer(delay, Resume::Activity(activity, attempt + 1));
            }
            return match activity {
                Activity::List => self.report(err.clone()),
                Activity::Write(index) => {
                    self.settle(index, Some(err.error_message.clone()), false)
                }
            };
        }
        let raw = output.context("missing export activity result")?;
        ensure!(
            raw.trim_start().starts_with('{'),
            "expected export activity result object"
        );
        match activity {
            Activity::List => match self.page(raw) {
                Ok(batch) => {
                    self.batch = batch;
                    if self.batch.ids.is_empty() {
                        if self.batch.next_key.is_some() {
                            self.commit()
                        } else {
                            self.drained()
                        }
                    } else {
                        self.window()
                    }
                }
                Err(err) => self.report(failure(err.to_string())),
            },
            Activity::Write(index) => {
                let result: Outcome = serde_json::from_str(raw)?;
                let expected = self.batch.ids.get(index).context("missing export slot")?;
                ensure!(
                    result
                        .instance_id
                        .as_ref()
                        .is_none_or(|id| id.is_empty() || id == expected),
                    "unexpected exported instance ID"
                );
                let skipped = result.skip_reason.is_some_and(|reason| !reason.is_empty());
                let error = (!result.success).then(|| result.error.unwrap_or_default());
                self.settle(index, error, skipped)
            }
        }
    }

    fn page(&self, raw: &str) -> Result<Batch> {
        // Go encodes an empty slice as [] or null. Missing InstanceIds could
        // instead be an unrelated payload and must never complete a job.
        let value: Value = serde_json::from_str(raw)?;
        ensure!(value.get("InstanceIds").is_some(), "missing instance list");
        ensure!(
            value
                .get("NextCheckpoint")
                .is_none_or(|c| c.is_null() || c.is_object()),
            "invalid export checkpoint"
        );
        let page: Page = serde_json::from_value(value)?;
        let ids = page.instance_ids.unwrap_or_default();
        let next_key = page.next_checkpoint.map(|c| c.key);
        validate_page(&self.settings()?.filter, &ids, next_key.as_deref())?;
        Ok(Batch {
            scanned: ids.len(),
            ids,
            next_key,
            ..Default::default()
        })
    }

    fn window(&mut self) -> Result<()> {
        let start = self.batch.next_slot;
        let end = start
            .saturating_add(self.settings()?.parallel)
            .min(self.batch.ids.len());
        self.batch.next_slot = end;
        for slot in start..end {
            self.schedule(Activity::Write(slot), 0)?;
        }
        Ok(())
    }

    fn settle(&mut self, index: usize, error: Option<String>, skipped: bool) -> Result<()> {
        if let Some(message) = error {
            let reason = if message.is_empty() {
                "unknown error".to_owned()
            } else {
                message
            };
            self.batch.failed.insert(index, reason);
        } else if !skipped {
            self.batch.exported += 1;
        }
        // A retry timer occupies the same slot until its activity settles.
        if !self.pending.is_empty() {
            return Ok(());
        }
        if self.batch.next_slot < self.batch.ids.len() {
            return self.window();
        }
        if self.batch.failed.is_empty() {
            return self.commit();
        }
        if let Some(&delay) = PAGE_DELAYS.get(self.batch.round) {
            let batch = &mut self.batch;
            let mut slot = 0;
            batch.ids.retain(|_| {
                let retry = batch.failed.contains_key(&slot);
                slot += 1;
                retry
            });
            batch.failed.clear();
            batch.next_slot = 0;
            batch.round += 1;
            return self.timer(delay, Resume::Page);
        }
        self.commit_failure()
    }

    fn commit(&mut self) -> Result<()> {
        let mut body = json!({
            "RunToken":self.run.run_token,"ScannedInstances":self.batch.scanned,
            "ExportedInstances":self.batch.exported
        });
        let after = if let Some(key) = &self.batch.next_key {
            body["Checkpoint"] = json!({"LastInstanceKey":key});
            AfterCommit::More
        } else {
            AfterCommit::Drained
        };
        self.call("CommitCheckpoint", Some(body), EntityStep::Commit(after))
    }

    fn commit_failure(&mut self) -> Result<()> {
        let last = instant(
            DateTime::from_timestamp(self.clock.seconds, u32::try_from(self.clock.nanos)?)
                .context("invalid export failure timestamp")?,
        );
        let attempts = self.batch.round + 1;
        let mut failures = Vec::with_capacity(self.batch.failed.len());
        let mut summary = String::new();
        for (&slot, reason) in &self.batch.failed {
            let id = self
                .batch
                .ids
                .get(slot)
                .context("unknown failed export slot")?;
            if failures.len() < 10 {
                if !summary.is_empty() {
                    summary.push_str("; ");
                }
                write!(summary, "InstanceId: {id}, Reason: {reason}")?;
            }
            failures.push(
                json!({"InstanceId":id,"Reason":reason,"AttemptCount":attempts,"LastAttempt":last}),
            );
        }
        if failures.len() > 10 {
            write!(summary, " ... and {} more failures", failures.len() - 10)?;
        }
        let message = format!(
            "export job {:?} batch export failed after {attempts} retry attempts. Failure details: {summary}",
            self.run.job_entity_id.key()
        );
        let body = json!({
            "RunToken":self.run.run_token,"Failures":failures,"ScannedInstances":0,"ExportedInstances":0
        });
        self.call(
            "CommitCheckpoint",
            Some(body),
            EntityStep::Commit(AfterCommit::Failed(message)),
        )
    }

    fn drained(&mut self) -> Result<()> {
        match self.settings()?.mode {
            ExportMode::Continuous => self.timer(IDLE_SECONDS, Resume::Idle),
            ExportMode::Batch => self.call(
                "MarkAsCompleted",
                Some(json!({"RunToken":self.run.run_token})),
                EntityStep::Finish,
            ),
        }
    }
}
