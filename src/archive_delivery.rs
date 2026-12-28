//! Python history-export entity and isolated page delivery over [RewindStore].
//! Adapted from Microsoft durabletask-python/durabletask/extensions/history_export
//! (entity.py, activities.py and orchestrator.py). See licenses/python.txt.
//!
//! Create a job with [LocalArchive::client], call [LocalArchive::run_batch]
//! with an immutable local store, then use the client to inspect or delete it.
//! The host drives execution explicitly. No background tasks or remote I/O.
use crate::{
    EntityId,
    entity_dispatch::{EntityContext, EntityRegistry, OperationFailure},
    export_client::{
        ExportBackend, ExportHistoryClient, ExportWorker, storage::validate_blob_name,
    },
    export_encoding::{
        assert_valid_transition, content_encoding_for, content_type_for, file_extension_for,
        orchestration_state_to_dict, python_failure, serialize_history,
    },
    export_models::{
        ExportDestination, ExportFailure, ExportFormat, ExportJobConfiguration, ExportJobState,
        ExportJobStatus as Status, ExportMode, ExportTime,
    },
    memory_query,
    memory_rewind::RewindStore,
    wire::{
        CreateInstanceRequest, EntityBatchRequest, EntityMetadata, ListInstanceIdsRequest,
        OperationRequest, OrchestrationState, OrchestrationStatus as S, QueryEntitiesRequest,
        QueryEntitiesResponse, StartNewOrchestrationAction, history_event::EventType as Event,
        operation_action::OperationActionType as Action, operation_result::ResultType as Outcome,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::DateTime;
use prost_types::Timestamp;
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    time::{Duration, SystemTime},
};

const ENTITY: &str = "exportjobentity";
const DRIVER: &str = "export_job_orchestrator";

fn time(at: Timestamp) -> Result<ExportTime> {
    ensure!((0..1_000_000_000).contains(&at.nanos), "invalid timestamp");
    Ok(DateTime::from_timestamp(at.seconds, at.nanos.try_into()?)
        .context("invalid timestamp")?
        .into())
}
fn stamp(t: ExportTime) -> Timestamp {
    Timestamp {
        seconds: t.utc().timestamp(),
        nanos: t.utc().timestamp_subsec_nanos() as i32,
    }
}

/// Register the Python protocol on a registry serving the corresponding orchestrator.
///
/// # Errors
/// Rejects duplicate registrations.
pub fn register(registry: &mut EntityRegistry) -> Result<()> {
    registry.register(ENTITY, operation)
}
#[derive(Deserialize)]
struct Create {
    config: ExportJobConfiguration,
    created_at: Option<ExportTime>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct Progress {
    scanned_delta: i64,
    exported_delta: i64,
    failed_delta: i64,
    checkpoint_time: Option<ExportTime>,
    failures: Option<Vec<ExportFailure>>,
    mark_failed_on_batch: bool,
}
fn transition(id: &str, operation: &str, from: Option<Status>, to: Status) -> Result<()> {
    assert_valid_transition(operation, from, to, Some(id))
        .map_err(|e| OperationFailure(python_failure(&e)).into())
}
fn add(counter: &mut i64, change: i64) -> Result<()> {
    ensure!(change >= 0, "checkpoint deltas must be non-negative");
    *counter = counter
        .checked_add(change)
        .context("checkpoint counter overflow")?;
    Ok(())
}
fn checkpoint(state: &mut ExportJobState, id: &str, raw: Value, now: ExportTime) -> Result<()> {
    let delta = Progress::deserialize(&raw)?;
    let failures = delta.failures.unwrap_or_default();
    let failed = delta.mark_failed_on_batch && !failures.is_empty();
    let target = if failed {
        Status::Failed
    } else {
        Status::Active
    };
    transition(id, "commit_checkpoint", Some(state.status), target)?;
    add(&mut state.scanned_instances, delta.scanned_delta)?;
    add(&mut state.exported_instances, delta.exported_delta)?;
    add(&mut state.failed_instances, delta.failed_delta)?;
    if let Some(cursor) = raw.get("last_instance_key") {
        state.checkpoint.last_instance_key = serde_json::from_value(cursor.clone())?;
    }
    state.last_checkpoint_time = Some(delta.checkpoint_time.unwrap_or(now));
    if failed {
        let mut summary = failures
            .iter()
            .take(10)
            .map(|f| format!("{}: {}", f.instance_id, f.reason))
            .collect::<Vec<_>>()
            .join("; ");
        if failures.len() > 10 {
            write!(summary, "; ... and {} more failures", failures.len() - 10)?;
        }
        state.last_error = Some(format!(
            "Batch export failed after retries. Failures: {summary}"
        ));
        state.status = Status::Failed;
    }
    state.failures.extend(failures);
    Ok(())
}
fn operation(ctx: &mut EntityContext<'_>) -> Result<Option<ExportJobState>> {
    if ctx.operation() == "delete" {
        ctx.delete_state();
        return Ok(None);
    }
    let current = ctx.state::<ExportJobState>()?;
    let id = ctx.id().key().to_owned();
    let now = time(ctx.current_time())?;
    let mut state = match ctx.operation() {
        "get" => return Ok(current),
        "create" => {
            ensure!(!id.is_empty(), "job ID required");
            transition(
                &id,
                "create",
                current.as_ref().map(|s| s.status),
                Status::Active,
            )?;
            let input = ctx.input::<Create>()?;
            let driver = format!("export-job-{id}");
            let mut fresh =
                ExportJobState::new(input.config, input.created_at.unwrap_or(now), None);
            let start = StartNewOrchestrationAction {
                name: DRIVER.into(),
                instance_id: driver.clone(),
                input: Some(json!({"job_id":id,"config":fresh.config}).to_string()),
                ..Default::default()
            };
            match ctx.start_orchestration(start) {
                Ok(()) => fresh.orchestrator_instance_id = Some(driver),
                Err(error) => {
                    fresh.status = Status::Failed;
                    fresh.last_error = Some(format!("Failed to schedule orchestrator: {error}"));
                }
            }
            fresh
        }
        op @ ("commit_checkpoint" | "mark_failed" | "mark_completed") => {
            let Some(mut state) = current else {
                return Ok(None);
            };
            if op == "commit_checkpoint" {
                checkpoint(&mut state, &id, ctx.input()?, now)?;
            } else {
                let target = if op == "mark_failed" {
                    Status::Failed
                } else {
                    Status::Completed
                };
                transition(&id, op, Some(state.status), target)?;
                if state.status == Status::Failed {
                    return Ok(Some(state));
                }
                state.status = target;
                state.last_error = if target == Status::Failed {
                    ctx.optional_input::<Value>()?.and_then(|p| {
                        p["reason"]
                            .as_str()
                            .filter(|v| !v.is_empty())
                            .map(String::from)
                    })
                } else {
                    None
                };
            }
            state
        }
        _ => bail!("unknown export entity operation"),
    };
    state.last_modified_at = now;
    ctx.set_state(&state)?;
    Ok(Some(state))
}

/// Compute the Python archive key using .NET round-trip UTC timestamps.
#[must_use]
pub fn blob_name(id: &str, at: ExportTime, prefix: Option<&str>, format: &ExportFormat) -> String {
    let key = format!(
        "{}.{:06}0+00:00|{id}",
        at.utc().format("%Y-%m-%dT%H:%M:%S"),
        at.utc().timestamp_subsec_micros()
    );
    let mut name = String::new();
    if let Some(p) = prefix.filter(|p| !p.is_empty()) {
        name.push_str(p.trim_end_matches('/'));
        name.push('/');
    }
    for byte in digest(&SHA256, key.as_bytes()).as_ref() {
        write!(name, "{byte:02x}").expect("writing a string");
    }
    name.push_str(file_extension_for(format));
    name
}

/// Input for the Python export activity.
#[derive(Deserialize, Serialize)]
pub struct ArchiveRequest {
    /// Source instance.
    pub instance_id: String,
    /// Archive encoding.
    #[serde(default)]
    pub format: ExportFormat,
    /// Destination authorized by the local writer.
    pub destination: ExportDestination,
}
/// Python activity outcome. Data errors are returned to the page driver.
#[derive(Serialize, Debug)]
pub struct Delivery {
    /// Requested instance.
    pub instance_id: String,
    /// True after the complete object was stored.
    pub success: bool,
    /// Per-instance failure.
    pub error: Option<String>,
}
/// A published object and its storage headers.
pub struct ArchiveBlob {
    /// Document bytes, including gzip framing when selected.
    pub payload: Vec<u8>,
    /// Decoded content type.
    pub content_type: &'static str,
    /// HTTP content encoding.
    pub content_encoding: Option<&'static str>,
    /// Instance identifier for container listing.
    pub metadata: Value,
}

/// A single isolated container, entity registry and local scheduler. Dropping this
/// value discards all state. Output capacity counts stored payload bytes.
pub struct LocalArchive {
    registry: EntityRegistry,
    jobs: BTreeMap<String, EntityMetadata>,
    drivers: BTreeMap<String, OrchestrationState>,
    container: String,
    objects: BTreeMap<String, ArchiveBlob>,
    available: usize,
}

impl LocalArchive {
    /// Allocate an empty store. No credentials or network connection are used.
    ///
    /// # Errors
    /// Rejects a missing container.
    pub fn new(container: &str, capacity: usize) -> Result<Self> {
        ensure!(!container.trim().is_empty(), "container required");
        let mut registry = EntityRegistry::default();
        register(&mut registry)?;
        Ok(Self {
            registry,
            jobs: BTreeMap::new(),
            drivers: BTreeMap::new(),
            container: container.into(),
            objects: BTreeMap::new(),
            available: capacity,
        })
    }
    /// Manage this archive through the regular Python-protocol SDK client.
    pub fn client(&mut self) -> ExportHistoryClient<'_, Self> {
        ExportHistoryClient::new(self).with_worker(ExportWorker::Python)
    }
    /// Inspect completed objects without exposing staging or job state.
    #[must_use]
    pub fn objects(&self) -> &BTreeMap<String, ArchiveBlob> {
        &self.objects
    }

    /// Deliver a single instance from a stable local history snapshot.
    pub fn deliver(&mut self, hub: &RewindStore, request: &ArchiveRequest) -> Delivery {
        let error = self
            .write_instance(hub, request)
            .err()
            .map(|e| e.to_string());
        Delivery {
            instance_id: request.instance_id.clone(),
            success: error.is_none(),
            error,
        }
    }
    fn write_instance(&mut self, hub: &RewindStore, request: &ArchiveRequest) -> Result<()> {
        let id = &request.instance_id;
        ensure!(
            request.destination.container() == self.container,
            "container not authorized"
        );
        let instance = hub
            .instances
            .get(id)
            .with_context(|| format!("instance {id:?} no longer exists or has been purged"))?;
        ensure!(
            matches!(instance.status, S::Completed | S::Failed | S::Terminated),
            "instance {id:?} is no longer terminal (runtime_status={})",
            instance.status.as_str_name()
        );
        let at = instance.completed_at.context("missing completion time")?;
        let completion = instance.completion.as_ref().context("missing completion")?;
        ensure!(
            completion.orchestration_status == i32::from(instance.status),
            "completion status mismatch"
        );
        let mut state = OrchestrationState {
            instance_id: id.clone(),
            execution_id: Some(instance.execution().into()),
            orchestration_status: instance.status.into(),
            completed_timestamp: Some(at),
            last_updated_timestamp: Some(at),
            output: completion.result.clone(),
            failure_details: completion.failure_details.clone(),
            ..Default::default()
        };
        ensure!(
            matches!(instance.history.last().and_then(|e|e.event_type.as_ref()), Some(Event::ExecutionCompleted(end)) if end==completion),
            "history is incomplete"
        );
        let mut observed = false;
        for event in &instance.history {
            if let Some(Event::ExecutionStarted(start)) = &event.event_type {
                let identity = start
                    .orchestration_instance
                    .as_ref()
                    .context("missing execution identity")?;
                ensure!(
                    identity.instance_id == *id
                        && identity.execution_id.as_deref() == Some(instance.execution())
                        && !instance.execution().is_empty(),
                    "history execution mismatch"
                );
                state.name.clone_from(&start.name);
                state.input.clone_from(&start.input);
                state.created_timestamp = event.timestamp;
                observed = true;
            }
        }
        ensure!(observed, "missing start event");
        let metadata = orchestration_state_to_dict(&state)?;
        let name = blob_name(
            id,
            time(at)?,
            request.destination.prefix.as_deref(),
            &request.format,
        );
        validate_blob_name(&name)?;
        let payload =
            serialize_history(&instance.history, id, &request.format, metadata.as_object())?;
        let previous = self.objects.get(&name).map_or(0, |v| v.payload.len());
        let remaining = (self.available + previous)
            .checked_sub(payload.len())
            .context("disk full")?;
        self.objects.insert(
            name,
            ArchiveBlob {
                payload,
                content_type: content_type_for(&request.format),
                content_encoding: content_encoding_for(&request.format),
                metadata: json!({"instance_id":id}),
            },
        );
        self.available = remaining;
        Ok(())
    }
    fn apply(&mut self, id: &EntityId, op: &str, input: Option<Value>) -> Result<()> {
        ensure!(
            id.name() == ENTITY && !id.key().is_empty() && !id.key().contains('@'),
            "invalid archive entity"
        );
        let key = id.to_string();
        let batch = self.registry.execute(
            EntityBatchRequest {
                instance_id: key.clone(),
                entity_state: self
                    .jobs
                    .get(&key)
                    .and_then(|row| row.serialized_state.clone()),
                operations: vec![OperationRequest {
                    operation: op.into(),
                    request_id: uuid::Uuid::new_v4().to_string(),
                    input: input.map(|v| v.to_string()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            String::new(),
        )?;
        if let Some(failure) = batch.failure_details {
            bail!("{}", failure.error_message);
        }
        let modified = match batch.results.first().and_then(|r| r.result_type.as_ref()) {
            Some(Outcome::Success(success)) => success.end_time_utc,
            Some(Outcome::Failure(failure)) => bail!(
                "{}",
                failure
                    .failure_details
                    .as_ref()
                    .context("missing entity failure")?
                    .error_message
            ),
            None => bail!("missing entity outcome"),
        };
        for action in batch.actions {
            let Some(Action::StartNewOrchestration(start)) = action.operation_action_type else {
                bail!("unexpected archive action")
            };
            ensure!(
                start.name == DRIVER && start.instance_id == format!("export-job-{}", id.key()),
                "unexpected archive driver"
            );
            self.drivers.insert(
                start.instance_id.clone(),
                OrchestrationState {
                    instance_id: start.instance_id,
                    name: start.name,
                    input: start.input,
                    created_timestamp: start.request_time,
                    orchestration_status: S::Pending.into(),
                    ..Default::default()
                },
            );
        }
        if let Some(raw) = batch.entity_state {
            self.jobs.insert(
                key.clone(),
                EntityMetadata {
                    instance_id: key,
                    last_modified_time: modified,
                    serialized_state: Some(raw),
                    ..Default::default()
                },
            );
        } else {
            self.jobs.remove(&key);
        }
        Ok(())
    }

    /// Run the scheduled batch locally. Each page is delivered serially from the
    /// supplied snapshot. Failed pages get three attempts without remote backoff.
    /// Inspect the job status for per-instance delivery failures.
    ///
    /// # Errors
    /// Rejects unknown, inactive or continuous jobs and inconsistent driver state.
    /// Propagates query and entity dispatch errors.
    pub fn run_batch(&mut self, job_id: &str, hub: &RewindStore) -> Result<()> {
        self.run_batch_with(job_id, || Ok(hub))
    }

    /// Return a scheduled or completed driver until the client purges it.
    #[must_use]
    pub fn driver(&self, instance_id: &str) -> Option<&OrchestrationState> {
        self.drivers.get(instance_id)
    }

    /// Resolve the source after validating a scheduled batch. A resolver error
    /// fails both the driver and the job. Return only safe diagnostic text.
    ///
    /// # Errors
    /// Returns the resolver error or an error from [Self::run_batch].
    pub fn run_batch_with<'a>(
        &mut self,
        job_id: &str,
        resolve: impl FnOnce() -> Result<&'a RewindStore>,
    ) -> Result<()> {
        self.run(job_id, ExportMode::Batch, resolve)
    }

    /// Process at most one page and leave a continuous driver running.
    /// Supply successive snapshots in completion order. New keys must sort
    /// after the last delivered (completion time, instance ID) pair.
    ///
    /// # Errors
    /// Rejects deleted, inactive or mismatched jobs and invalid snapshots.
    pub fn run_continuous_page(&mut self, job_id: &str, hub: &RewindStore) -> Result<()> {
        self.run(job_id, ExportMode::Continuous, || Ok(hub))
    }

    fn run<'a>(
        &mut self,
        job_id: &str,
        mode: ExportMode,
        resolve: impl FnOnce() -> Result<&'a RewindStore>,
    ) -> Result<()> {
        let entity = EntityId::python(ENTITY, job_id)?;
        let raw = self
            .jobs
            .get(&entity.to_string())
            .and_then(|row| row.serialized_state.as_deref())
            .context("missing export job")?;
        let state: ExportJobState = serde_json::from_str(raw)?;
        ensure!(
            state.status == Status::Active && state.config.options().mode == mode,
            "expected active {mode:?} job"
        );
        let driver = state
            .orchestrator_instance_id
            .as_deref()
            .context("missing driver ID")?;
        let scheduled = self
            .drivers
            .get(driver)
            .context("missing scheduled export")?;
        ensure!(
            scheduled.orchestration_status == i32::from(S::Pending)
                || (mode == ExportMode::Continuous
                    && scheduled.orchestration_status == i32::from(S::Running)),
            "inactive driver"
        );
        let payload: Value = serde_json::from_str(
            scheduled
                .input
                .as_deref()
                .context("missing driver payload")?,
        )?;
        ensure!(
            payload["job_id"] == job_id
                && payload["config"] == serde_json::to_value(&state.config)?,
            "scheduled export mismatch"
        );
        let result = resolve().and_then(|hub| self.export_pages(&entity, hub, &state));
        if let Err(error) = &result {
            self.apply(
                &entity,
                "mark_failed",
                Some(json!({"reason":error.to_string()})),
            )?;
        }
        let record = self
            .drivers
            .get_mut(driver)
            .context("driver removed during delivery")?;
        let status = match &result {
            Ok(true) => S::Running,
            Ok(false) => S::Completed,
            Err(error) => {
                record.failure_details = Some(crate::failure_properties::from_error(error, |_| {
                    BTreeMap::new()
                }));
                S::Failed
            }
        };
        record.orchestration_status = status.into();
        record.completed_timestamp = status.is_complete().then(|| SystemTime::now().into());
        result.map(|_| ())
    }
    fn export_pages(
        &mut self,
        id: &EntityId,
        hub: &RewindStore,
        state: &ExportJobState,
    ) -> Result<bool> {
        let config = state.config.options();
        let filter = &config.filter;
        let end = filter.completed_time_to.map(stamp);
        // The local scheduler includes its upper bound. Python batches exclude it.
        let rows: Vec<_> = hub
            .instances
            .iter()
            .filter_map(|(key, instance)| {
                let at = instance.completed_at?;
                end.is_none_or(|end| (at.seconds, at.nanos) < (end.seconds, end.nanos))
                    .then(|| OrchestrationState {
                        instance_id: key.clone(),
                        orchestration_status: instance.status.into(),
                        completed_timestamp: Some(at),
                        ..Default::default()
                    })
            })
            .collect();
        let mut cursor = state.checkpoint.last_instance_key.clone();
        loop {
            let page = memory_query::list_instance_ids(
                &rows,
                ListInstanceIdsRequest {
                    runtime_status: filter
                        .effective_runtime_status()
                        .iter()
                        .map(|s| i32::from(*s))
                        .collect(),
                    completed_time_from: Some(stamp(filter.completed_time_from)),
                    completed_time_to: end,
                    page_size: config.max_instances_per_batch.try_into()?,
                    last_instance_key: cursor.clone(),
                },
            )?;
            let mut failures = Vec::new();
            for attempt in 1..=3 {
                failures.clear();
                for instance_id in &page.instance_ids {
                    let delivery = self.deliver(
                        hub,
                        &ArchiveRequest {
                            instance_id: instance_id.clone(),
                            format: config.format.clone(),
                            destination: config.destination.clone(),
                        },
                    );
                    if let Some(reason) = delivery.error {
                        failures.push(ExportFailure {
                            instance_id: delivery.instance_id,
                            reason,
                            attempt_count: attempt,
                            last_attempt: time(SystemTime::now().into())?,
                        });
                    }
                }
                if failures.is_empty() {
                    break;
                }
            }
            if !failures.is_empty() {
                let payload = json!({
                "failed_delta":failures.len(),
                "failures":failures,
                "mark_failed_on_batch":true
                });
                self.apply(id, "commit_checkpoint", Some(payload))?;
                return Ok(false);
            }
            let count = page.instance_ids.len();
            let mut next = page.last_instance_key;
            if config.mode == ExportMode::Continuous && next.is_none() {
                // The query omits its cursor on the final page. Retain the
                // same memory_query sort key so a later cycle can resume.
                use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
                let Some(last) = page.instance_ids.last() else {
                    return Ok(true);
                };
                let at = hub.instances[last]
                    .completed_at
                    .context("missing completion time")?;
                let nanos =
                    i64::try_from(i128::from(at.seconds) * 1_000_000_000 + i128::from(at.nanos))?;
                next = Some(format!("{nanos}:{}", URL_SAFE_NO_PAD.encode(last)));
            }
            ensure!(
                next.is_none() || next != cursor,
                "non-advancing instance cursor"
            );
            let payload = json!({
            "scanned_delta":count,
            "exported_delta":count,
            "last_instance_key":next.as_ref().or(cursor.as_ref())
            });
            self.apply(id, "commit_checkpoint", Some(payload))?;
            if config.mode == ExportMode::Continuous {
                return Ok(true);
            }
            if count == 0 || next.is_none() {
                break;
            }
            cursor = next;
        }
        self.apply(id, "mark_completed", None)?;
        Ok(false)
    }
}

impl ExportBackend for LocalArchive {
    async fn start_export(&mut self, _: CreateInstanceRequest) -> Result<String> {
        bail!("local archive accepts only Python export signals")
    }
    async fn wait_export(&mut self, id: &str, _: Duration) -> Result<OrchestrationState> {
        let state = self
            .drivers
            .get(id)
            .ok_or_else(|| tonic::Status::not_found("unknown local driver"))?;
        ensure!(
            state.orchestration_status().is_complete(),
            "local driver needs explicit execution"
        );
        Ok(state.clone())
    }
    async fn read_export(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        Ok(self.jobs.get(&id.to_string()).cloned())
    }
    async fn query_exports(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        memory_query::query_entities(&self.jobs.values().cloned().collect::<Vec<_>>(), request)
    }
    async fn signal_export(
        &mut self,
        id: &EntityId,
        operation: &str,
        input: Option<Value>,
    ) -> Result<()> {
        self.apply(id, operation, input)
    }
    async fn terminate_export(&mut self, id: &str, _: Option<Value>) -> Result<()> {
        let driver = self
            .drivers
            .get_mut(id)
            .ok_or_else(|| tonic::Status::not_found("unknown local driver"))?;
        if !driver.orchestration_status().is_complete() {
            driver.orchestration_status = S::Terminated.into();
            driver.completed_timestamp = Some(SystemTime::now().into());
        }
        Ok(())
    }
    async fn purge_export(&mut self, id: &str) -> Result<()> {
        if let Some(driver) = self.drivers.get(id) {
            ensure!(
                driver.orchestration_status().is_complete(),
                "cannot purge active driver"
            );
        }
        self.drivers.remove(id);
        Ok(())
    }
}

/// Build a single-container HTTPS policy for a Python-compatible archive writer.
/// The caller owns credentials and the transport. Use the returned policy to
/// authorize each blob target before sending its payload.
///
/// # Errors
/// Rejects missing or ambiguous credentials, insecure transport and broad access.
pub fn writer_policy(
    settings: crate::export_delivery::ArchiveOptions<'_>,
) -> Result<crate::blob_options::BlobPolicy> {
    use crate::blob_options::{BlobOptions, BlobPolicy};
    ensure!(
        !settings.allow_any_container
            && settings.allowed_containers.is_empty()
            && !settings.allow_insecure_http,
        "archive writer requires a single HTTPS container"
    );
    ExportDestination::for_blob(settings.container, "")?;
    let mut options = match (
        settings.connection_string.is_empty(),
        settings.account_url.is_empty(),
        settings.token_credential,
    ) {
        (true, false, true) => BlobOptions::identity(settings.account_url),
        (false, true, false) => BlobOptions::connection_string(settings.connection_string),
        _ => bail!("supply a connection string or an account URL and token credential"),
    };
    options.container = settings.container;
    options.compression_enabled = false;
    Ok(BlobPolicy::new(options)?)
}

/// One Go sample export configuration, without any service connection.
pub struct SampleScenario {
    /// Command-line selector.
    pub name: &'static str,
    /// Export window behavior.
    pub mode: ExportMode,
    /// Archive representation.
    pub kind: crate::export_models::ExportFormatKind,
    /// Exercise job recreation after completion.
    pub recreate: bool,
}

/// Select the Go history sample matrix. Pass the explicit value of
/// DTS_SAMPLE_ISOLATED_TASKHUB for the intended connection. A naming convention
/// cannot guarantee that a window will exclude other people's histories.
///
/// # Errors
/// Rejects missing isolation acknowledgement, an empty hub or an unknown selection.
pub fn sample_plan<C>(
    options: &crate::connection_options::ConnectionOptions<C>,
    acknowledgement: Option<&str>,
    selection: &str,
) -> Result<Vec<SampleScenario>> {
    use crate::export_models::{
        ExportFormatKind::{Json, JsonlGzip},
        ExportMode::{Batch, Continuous},
    };
    ensure!(
        !options.hub.trim().is_empty() && acknowledgement == Some("1"),
        "an explicitly isolated task hub is required"
    );
    let selected: Vec<_> = [
        ("batch-jsonl", Batch, JsonlGzip, true),
        ("batch-json", Batch, Json, false),
        ("continuous-jsonl", Continuous, JsonlGzip, false),
        ("continuous-json", Continuous, Json, false),
    ]
    .into_iter()
    .filter(|(name, ..)| selection == "all" || *name == selection)
    .map(|(name, mode, kind, recreate)| SampleScenario {
        name,
        mode,
        kind,
        recreate,
    })
    .collect();
    ensure!(!selected.is_empty(), "unknown archive scenario");
    Ok(selected)
}

/// Transactional block delivery for Go history archives.
pub mod blocks;

/// Decode an exported Go event array or a gzip JSONL object. Limit the
/// uncompressed input bytes before constructing the event maps.
///
/// # Errors
/// Rejects oversize, corrupt or malformed histories and non-object events.
pub fn decode_history_object(
    bytes: &[u8],
    kind: crate::export_models::ExportFormatKind,
    limit: usize,
) -> Result<Vec<serde_json::Map<String, Value>>> {
    use crate::{
        export_models::ExportFormatKind as Kind,
        payload_transport::{Compression, Gzip},
    };
    match kind {
        Kind::Json => {
            ensure!(bytes.len() <= limit, "archive exceeds decoded byte limit");
            Ok(serde_json::from_slice(bytes)?)
        }
        Kind::JsonlGzip => {
            let decoded = Gzip.decode(bytes, limit)?;
            std::str::from_utf8(&decoded)?
                .lines()
                .filter(|line| !line.trim().is_empty())
                .map(|line| Ok(serde_json::from_str(line)?))
                .collect()
        }
    }
}

impl ArchiveBlob {
    /// Publish a Python archive using a caller-authorized destination. The
    /// Python content coding is independent of the Go opaque gzip convention.
    ///
    /// # Errors
    /// Returns validation, container initialization, staging or commit errors.
    pub async fn publish(
        &self,
        backend: &mut impl crate::export_delivery::BlobStager,
        policy: &crate::blob_options::BlobPolicy,
        container: &str,
        name: &str,
    ) -> Result<()> {
        use crate::{export_client::storage::ExportUpload, export_delivery::ContainerError};
        ExportDestination::for_blob(container, "")?;
        validate_blob_name(name)?;
        let target = policy.authorize(&format!("blob:v1:{container}:{name}"))?;
        let mut headers =
            BTreeMap::from([("Content-Type".to_owned(), self.content_type.to_owned())]);
        if let Some(encoding) = self.content_encoding {
            headers.insert("Content-Encoding".into(), encoding.into());
        }
        if let Some(id) = self.metadata["instance_id"].as_str() {
            use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
            headers.insert(
                "x-ms-meta-instanceIdBase64".into(),
                URL_SAFE_NO_PAD.encode(id),
            );
        }
        match backend.create_container(&target).await {
            Ok(()) | Err(ContainerError::AlreadyExists) => {}
            Err(error) => return Err(error.into()),
        }
        let mut upload = backend.stage(target, headers).await?;
        upload.write(&self.payload).await?;
        upload.commit().await
    }
}

/// Local Go export execution over an isolated SDK scheduler.
pub mod local_go;
