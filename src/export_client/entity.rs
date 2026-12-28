//! Go export job lifecycle adapted from Microsoft durabletask-go/exporthistory/
//! entity.go, options.go and errors.go. The caller supplies the orchestration
//! and activities separately. This module never contacts blob storage.

use super::{
    ExportFormatKind, ExportJobStatus as Status, ExportWorker, GO_ZERO,
    snapshot::{self, GoExportDestination, GoExportFormat},
    unique_id, validate_destination,
};
use crate::{
    entity_dispatch::{EntityContext, EntityRegistry, OperationFailure},
    wire::{StartNewOrchestrationAction, TaskFailureDetails},
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::{Value, json};

/// Register the Go ExportJob entity on an explicitly selected registry.
/// Use only with a compatible system orchestrator and a dedicated hub.
///
/// # Errors
/// Returns a registration error if the entity name is already in use.
pub fn register(registry: &mut EntityRegistry) -> Result<()> {
    registry.register(ExportWorker::Go.entity(), handle)
}

/// Check a canonical Go operation name and its proposed lifecycle transition.
/// Reads, deletion and unknown operations do not change lifecycle status.
#[must_use]
pub fn valid_transition(operation: &str, from: Status, to: Status) -> bool {
    match operation {
        "Create" => {
            to == Status::Active
                && matches!(from, Status::Pending | Status::Failed | Status::Completed)
        }
        "MarkAsCompleted" => from == Status::Active && to == Status::Completed,
        "MarkAsFailed" => from == Status::Active && to == Status::Failed,
        _ => false,
    }
}

fn code(status: Status) -> i32 {
    match status {
        Status::Pending => 0,
        Status::Active => 1,
        Status::Failed => 2,
        Status::Completed => 3,
    }
}

fn transition(id: &str, op: &str, from: Status, to: Status) -> Result<()> {
    if valid_transition(op, from, to) {
        return Ok(());
    }
    Err(OperationFailure(TaskFailureDetails {
        error_type: "ExportJobInvalidTransitionException".into(),
        error_message: format!(
            "cannot transition export job {id:?} from {from:?} to {to:?} during {op}"
        ),
        properties: [
            ("jobId".into(), id.to_owned().into()),
            ("operation".into(), op.to_owned().into()),
            ("from".into(), f64::from(code(from)).into()),
            ("to".into(), f64::from(code(to)).into()),
        ]
        .into(),
        ..Default::default()
    })
    .into())
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Create {
    job_id: String,
    mode: i32,
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_from: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "snapshot::read_time")]
    completed_time_to: Option<DateTime<Utc>>,
    runtime_status: Option<Vec<i32>>,
    max_instances_per_batch: Option<i32>,
    destination: Option<GoExportDestination>,
    format: Option<GoExportFormat>,
}

impl Create {
    fn configure(self, id: &str, now: DateTime<Utc>) -> Result<Value> {
        ensure!(
            self.job_id == id,
            "creation job ID does not match entity key"
        );
        ensure!(
            !id.trim().is_empty() && !id.contains(['@', '\0', '\r', '\n', '\t']),
            "invalid export job ID"
        );
        let start = self.completed_time_from.filter(|t| *t != GO_ZERO);
        let end = self.completed_time_to.filter(|t| *t != GO_ZERO);
        let start = match self.mode {
            1 => {
                let start = start.context("CompletedTimeFrom is required")?;
                let end = end.context("CompletedTimeTo is required")?;
                ensure!(end > start, "invalid completion window");
                ensure!(
                    end <= now + TimeDelta::minutes(5),
                    "CompletedTimeTo cannot be in the future"
                );
                start
            }
            2 => {
                ensure!(end.is_none(), "continuous export cannot have an end time");
                start.unwrap_or(now)
            }
            _ => bail!("unknown export mode"),
        };
        let batch = match self.max_instances_per_batch.unwrap_or_default() {
            0 => 100,
            n @ 1..=1000 => n,
            _ => bail!("batch size must be between 1 and 1000"),
        };
        let statuses = self
            .runtime_status
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| vec![1, 3, 5]);
        ensure!(
            statuses.iter().all(|s| matches!(s, 1 | 3 | 5)),
            "expected terminal statuses only"
        );
        let destination = self.destination.context("export destination is required")?;
        let container = destination.container.context("missing container")?;
        let prefix = destination.prefix.unwrap_or_default();
        validate_destination(id, &container, &prefix)?;
        let mut dest = json!({"Container":container});
        if !prefix.is_empty() {
            dest["Prefix"] = prefix.into();
        }
        let kind = match self
            .format
            .as_ref()
            .and_then(|f| f.kind)
            .unwrap_or_default()
        {
            ExportFormatKind::Json => "Json",
            ExportFormatKind::JsonlGzip => "Jsonl",
        };
        let schema = self
            .format
            .and_then(|f| f.schema_version)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "1.0".into());
        Ok(json!({
            "Mode": self.mode,
            "Filter": {
                "CompletedTimeFrom": instant(start),
                "CompletedTimeTo": end.map(instant),
                "RuntimeStatus": statuses,
            },
            "Destination": dest,
            "MaxParallelExports": 32,
            "MaxInstancesPerBatch": batch,
            "Format": {"Kind":kind,"SchemaVersion":schema}
        }))
    }
}

fn instant(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Mutation {
    run_token: Option<String>,
    error: Option<String>,
    scanned_instances: Option<i64>,
    exported_instances: Option<i64>,
    checkpoint: Option<Checkpoint>,
    failures: Option<Vec<Failure>>,
}

#[derive(Deserialize, serde::Serialize)]
struct Checkpoint {
    #[serde(rename = "LastInstanceKey", skip_serializing_if = "Option::is_none")]
    key: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Failure {
    instance_id: String,
    reason: String,
    #[serde(rename = "AttemptCount")]
    _attempt_count: i64,
    #[serde(rename = "LastAttempt", deserialize_with = "snapshot::read_time")]
    _last_attempt: Option<DateTime<Utc>>,
}

fn commit(state: &mut Value, status: Status, request: Mutation, now: &str) -> Result<()> {
    let failures = request.failures.unwrap_or_default();
    ensure!(
        request.checkpoint.is_none() || failures.is_empty(),
        "checkpoint and failures cannot be committed together"
    );
    for (key, delta) in [
        ("ScannedInstances", request.scanned_instances),
        ("ExportedInstances", request.exported_instances),
    ] {
        let delta = delta.unwrap_or_default();
        ensure!(
            delta >= 0,
            "checkpoint progress counts must not be negative"
        );
        state[key] = state[key]
            .as_i64()
            .unwrap_or_default()
            .checked_add(delta)
            .context("checkpoint progress overflow")?
            .into();
    }
    state["LastCheckpointTime"] = now.into();
    if let Some(cursor) = request.checkpoint {
        state["Checkpoint"] = serde_json::to_value(cursor)?;
    } else if !failures.is_empty() && valid_transition("MarkAsFailed", status, Status::Failed) {
        let mut summary = failures
            .iter()
            .take(10)
            .map(|f| format!("InstanceId: {}, Reason: {}", f.instance_id, f.reason))
            .collect::<Vec<_>>()
            .join("; ");
        if failures.len() > 10 {
            use std::fmt::Write;
            write!(summary, " ... and {} more failures", failures.len() - 10)?;
        }
        state["Status"] = code(Status::Failed).into();
        state["LastError"] =
            format!("Batch export failed after retries. Failures: {summary}").into();
    }
    Ok(())
}

// A damaged document may identify a different job. Never infer ownership
// from a prefix, even if the other job's key starts with this one.
fn cleanup_target(id: &str, raw: &str) -> String {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Generation {
        run_token: String,
        orchestrator_instance_id: String,
    }
    if !raw.trim_start().starts_with('{') {
        return String::new();
    }
    let Ok(generation) = serde_json::from_str::<Generation>(raw) else {
        return String::new();
    };
    let token = generation.run_token;
    if token.len() == 32
        && token
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        && generation.orchestrator_instance_id == format!("ExportJob-{id}-{token}")
    {
        generation.orchestrator_instance_id
    } else {
        String::new()
    }
}

fn handle(ctx: &mut EntityContext<'_>) -> Result<Option<Value>> {
    let id = ctx.id().key().to_owned();
    if ctx.operation().eq_ignore_ascii_case("Delete") {
        // Deletion can repair unreadable state. Never infer a cleanup
        // target from bytes rejected by the registry converter.
        let target = ctx
            .checked_state()
            .ok()
            .flatten()
            .map(|raw| cleanup_target(&id, raw))
            .unwrap_or_default();
        ctx.delete_state();
        return Ok(Some(target.into()));
    }
    let snapshot = ctx
        .checked_state()?
        .map(|raw| snapshot::go_state(&id, raw))
        .transpose()
        .context("failed to deserialize export job state")?;
    if ctx.operation().eq_ignore_ascii_case("Get") {
        return ctx.state();
    }
    let status = snapshot.map_or(Status::Pending, |s| s.status);
    update(ctx, &id, status).map_err(|error| {
        if error.is::<OperationFailure>() {
            return error;
        }
        let message = format!("{error:#}");
        OperationFailure(TaskFailureDetails {
            error_type: "ExportJobClientValidationException".into(),
            error_message: format!("validation failed for export job {id:?}: {message}"),
            properties: [
                ("jobId".into(), id.into()),
                ("message".into(), message.into()),
            ]
            .into(),
            ..Default::default()
        })
        .into()
    })?;
    Ok(None)
}

fn update(ctx: &mut EntityContext<'_>, id: &str, status: Status) -> Result<()> {
    let stamp = ctx.current_time();
    let now = DateTime::from_timestamp(stamp.seconds, stamp.nanos.try_into()?)
        .context("invalid entity time")?;
    let time = instant(now);
    let mut state = ctx.state::<Value>()?.unwrap_or(Value::Null);
    let op = ctx.operation();
    if op.eq_ignore_ascii_case("Create") {
        ensure!(ctx.has_input(), "export job creation options are required");
        let options = ctx.input::<Create>()?;
        transition(id, "Create", status, Status::Active)?;
        let config = options.configure(id, now)?;
        let token = unique_id();
        let created = state["CreatedAt"].as_str().unwrap_or(&time);
        let next = json!({
            "Status": code(Status::Active),
            "Config": config,
            "CreatedAt": created,
            "LastModifiedAt": time,
            "ScannedInstances": 0,
            "ExportedInstances": 0,
            "RunToken": token,
            "OrchestratorInstanceId": format!("ExportJob-{id}-{token}")
        });
        ctx.signal(
            &ctx.id().clone(),
            "Run",
            Some(json!({"RunToken":token})),
            None,
        )?;
        return ctx.set_state(&next);
    }
    let op = ["Run", "CommitCheckpoint", "MarkAsCompleted", "MarkAsFailed"]
        .into_iter()
        .find(|name| op.eq_ignore_ascii_case(name))
        .with_context(|| format!("export job does not support operation {op:?}"))?;
    if !ctx.has_state() {
        return Ok(());
    }
    if op == "CommitCheckpoint" {
        ensure!(ctx.has_input(), "checkpoint commit request is required");
    }
    let input = ctx.optional_input::<Mutation>()?.unwrap_or_default();
    let Some(token) = input.run_token.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    if state["RunToken"].as_str() != Some(token) {
        return Ok(());
    }
    // Normalize the aliases accepted by the sparse Go reader only on a
    // committed write. Old deliveries must leave the original bytes intact.
    let fields = state
        .as_object_mut()
        .context("expected Go export job object")?;
    for (alias, name) in [("status", "Status"), ("config", "Config")] {
        if let Some(value) = fields.remove(alias) {
            fields.insert(name.into(), value);
        }
    }
    match op {
        "Run" => {
            ensure!(
                state["Config"].is_object(),
                "export job configuration is missing"
            );
            ensure!(
                status == Status::Active,
                "export job must be in Active status to run"
            );
            let driver = state["OrchestratorInstanceId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .context("orchestration instance ID is missing")?;
            let payload = json!({"JobEntityId":ctx.id(),"RunToken":token,"ProcessedCycles":0});
            if let Err(error) = ctx.start_orchestration(StartNewOrchestrationAction {
                name: "ExportJobOrchestrator".into(),
                instance_id: driver.into(),
                version: Some(String::new()),
                input: Some(payload.to_string()),
                ..Default::default()
            }) {
                state["Status"] = code(Status::Failed).into();
                state["LastError"] = error.to_string().into();
            }
        }
        "CommitCheckpoint" => commit(&mut state, status, input, &time)?,
        _ => {
            let to = if op == "MarkAsCompleted" {
                Status::Completed
            } else {
                Status::Failed
            };
            transition(id, op, status, to)?;
            state["Status"] = code(to).into();
            if let Some(message) = input
                .error
                .filter(|s| to == Status::Failed && !s.is_empty())
            {
                state["LastError"] = message.into();
            } else if let Some(fields) = state.as_object_mut() {
                fields.remove("LastError");
            }
        }
    }
    state["LastModifiedAt"] = time.into();
    ctx.set_state(&state)
}
