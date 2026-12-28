//! Local execution of the Go export operations and job driver. Give this
//! worker a dedicated local host with no unrelated activities or entities.
//! Existing workflow histories can be imported through LocalHost::from_store.
//! Adapted from Microsoft durabletask-go/exporthistory and samples/exporthistory.
use super::{ArchiveBlob, LocalArchive};
use crate::{
    EntityId, HistoryQuery,
    entity_dispatch::EntityRegistry,
    export_client::{
        ExportBackend, ExportError, ExportHistoryClient, entity,
        orchestration::{list_terminal_instances, replay_turn},
        storage::{
            EXPORT_INSTANCE_HISTORY_ACTIVITY as WRITE, ExportObject, ExportRequest, ExportSink,
            ExportSource, ExportUpload, validate_blob_name,
        },
        worker::{
            EXPORT_JOB_ORCHESTRATOR as DRIVER, EXPORT_OPERATION_ORCHESTRATOR as OP,
            LIST_TERMINAL_INSTANCES_ACTIVITY as LIST,
        },
    },
    local_host::LocalHost,
    streamed_history::HistoryStream,
    wire::{
        ActivityResponse, CreateInstanceRequest, EntityMetadata, HistoryChunk, OrchestrationState,
        QueryEntitiesRequest, QueryEntitiesResponse, StreamInstanceHistoryRequest,
        work_item::Request,
    },
    worker_options::{Registry, VersionPolicy},
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::{Value, json};
use std::time::Duration;
use tonic::{Code, Status};

fn invalid(reason: &str) -> anyhow::Error {
    ExportError::Validation {
        job_id: String::new(),
        message: reason.into(),
    }
    .into()
}
fn service(code: Code) -> Status {
    Status::new(code, "local export scheduler operation failed")
}

/// Private data until a complete history has been encoded.
pub struct LocalUpload<'a> {
    sink: &'a mut LocalArchive,
    object: ExportObject,
    payload: Vec<u8>,
    remaining: Option<usize>,
}
impl ExportSink for LocalArchive {
    type Upload<'a> = LocalUpload<'a>;
    async fn begin(&mut self, object: ExportObject) -> Result<LocalUpload<'_>> {
        ensure!(
            object.container == self.container,
            "container not authorized"
        );
        validate_blob_name(&object.name)?;
        let previous = self
            .objects
            .get(&object.name)
            .map_or(0, |blob| blob.payload.len());
        let remaining = Some(self.available + previous);
        Ok(LocalUpload {
            sink: self,
            object,
            payload: Vec::new(),
            remaining,
        })
    }
}
impl ExportUpload for LocalUpload<'_> {
    async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.remaining = self.remaining.and_then(|n| n.checked_sub(bytes.len()));
        self.remaining.context("disk full")?;
        self.payload.extend_from_slice(bytes);
        Ok(())
    }
    async fn commit(self) -> Result<()> {
        let remaining = self.remaining.context("archive upload failed")?;
        let metadata = serde_json::to_value(self.object.azure_metadata())?;
        self.sink.objects.insert(
            self.object.name,
            ArchiveBlob {
                payload: self.payload,
                content_type: self.object.content_type,
                content_encoding: None,
                metadata,
            },
        );
        self.sink.available = remaining;
        Ok(())
    }
}

// Validate the bounded local snapshot before exposing it to the common exporter.
struct Source<'a>(&'a LocalHost, &'a HistoryQuery);
struct Snapshot(Option<HistoryChunk>);
impl HistoryStream for Snapshot {
    async fn next_chunk(&mut self) -> Result<Option<HistoryChunk>, Status> {
        Ok(self.0.take())
    }
}
impl ExportSource for Source<'_> {
    type Stream = Snapshot;
    async fn metadata(&mut self, id: &str) -> Result<Option<OrchestrationState>> {
        match self.0.metadata(id) {
            Ok(state) => Ok(Some(state)),
            Err(Code::NotFound) => Ok(None),
            Err(code) => Err(service(code).into()),
        }
    }
    async fn open(&mut self, request: StreamInstanceHistoryRequest) -> Result<Snapshot> {
        let execution = request.execution_id.context("missing pinned execution")?;
        let snapshot = self.0.history(&request.instance_id, self.1)?;
        ensure!(
            snapshot.execution_id.as_deref() == Some(execution.as_str()),
            "history execution changed"
        );
        Ok(Snapshot(Some(HistoryChunk {
            events: snapshot.events,
        })))
    }
}

/// A local export host. Activity-only use can omit the entity registry.
/// Listing requires only a source. Job registration requires all three services.
pub struct LocalExports {
    source: Option<LocalHost>,
    store: Option<LocalArchive>,
    registry: Option<EntityRegistry>,
    limits: Option<HistoryQuery>,
}
impl LocalExports {
    /// Assemble the available services without registering any handlers.
    #[must_use]
    pub fn new(
        source: Option<LocalHost>,
        store: Option<LocalArchive>,
        registry: Option<EntityRegistry>,
    ) -> Self {
        Self {
            source,
            store,
            registry,
            limits: None,
        }
    }
    /// Inspect the local scheduler and committed entity state.
    #[must_use]
    pub fn host(&self) -> Option<&LocalHost> {
        self.source.as_ref()
    }
    /// Advance the local clock so due timers can be serviced by [Self::drive].
    ///
    /// # Errors
    /// Rejects missing sources, invalid timestamps and backwards motion.
    pub fn advance_to(&mut self, at: prost_types::Timestamp) -> Result<()> {
        self.scheduler()?.advance_to(at).map_err(service)?;
        Ok(())
    }
    /// Inspect the committed archive.
    #[must_use]
    pub fn store(&self) -> Option<&LocalArchive> {
        self.store.as_ref()
    }
    fn scheduler(&mut self) -> Result<&mut LocalHost> {
        self.source
            .as_mut()
            .ok_or_else(|| invalid("no configured history source"))
    }
    /// Register the two Go orchestrations, their activities and job entity.
    /// Zero selects SDK defaults for the history limits.
    ///
    /// # Errors
    /// Rejects missing services, invalid limits and duplicate registrations.
    pub fn register(&mut self, max_events: i64, max_bytes: i64) -> Result<()> {
        let limits = HistoryQuery::new("", max_events, max_bytes)
            .map_err(|_| invalid("invalid export history query"))?;
        self.scheduler()?;
        self.store
            .as_ref()
            .ok_or_else(|| invalid("no configured store"))?;
        let registry = self
            .registry
            .as_mut()
            .ok_or_else(|| invalid("no configured entity registry"))?;
        entity::register(registry)?;
        self.limits = Some(limits);
        Ok(())
    }
    /// Registry snapshot for an automatic work subscription.
    ///
    /// # Errors
    /// Returns an error before successful registration.
    pub fn tasks(&self) -> Result<Registry<'static>> {
        ensure!(self.limits.is_some(), "export tasks are not registered");
        Ok(Registry {
            orchestrations: &[(DRIVER, ""), (OP, "")],
            activities: &[(LIST, ""), (WRITE, "")],
            entities: &["exportjob"],
        })
    }
    /// Allow the Go system workflows and activities under strict versioning.
    ///
    /// # Errors
    /// Propagates invalid task names from the worker policy.
    pub fn allow_unversioned(policy: &mut VersionPolicy) -> Result<()> {
        policy.allow_orchestrations(&[DRIVER, OP])?;
        policy.allow_activities(&[LIST, WRITE])
    }
    /// Borrow the local job management client.
    ///
    /// # Errors
    /// Requires a registered host.
    pub fn client(&mut self) -> Result<ExportHistoryClient<'_, Self>> {
        self.tasks()?;
        Ok(ExportHistoryClient::new(self))
    }
    /// Run one standalone or scheduler-delivered Go activity.
    ///
    /// # Errors
    /// Rejects unknown activities, missing services and invalid input.
    /// Propagates history and archive failures.
    pub async fn activity(&mut self, name: &str, input: Value) -> Result<Value> {
        let source = self
            .source
            .as_ref()
            .ok_or_else(|| invalid("no configured history source"))?;
        match name {
            LIST => {
                list_terminal_instances(input, async |query: &crate::InstanceIdQuery| {
                    query
                        .execute(async |req| source.list_instance_ids(req))
                        .await
                })
                .await
            }
            WRITE => {
                let sink = self
                    .store
                    .as_mut()
                    .ok_or_else(|| invalid("no configured store"))?;
                let request: ExportRequest = serde_json::from_value(input)?;
                let defaults = HistoryQuery::new("", 0, 0)?;
                let limits = self.limits.as_ref().unwrap_or(&defaults);
                let result = request
                    .execute(&mut Source(source, limits), sink, limits)
                    .await?;
                Ok(serde_json::to_value(result)?)
            }
            _ => bail!("unknown export activity"),
        }
    }

    fn turn(&mut self, id: &str) -> Result<bool> {
        let host = self.scheduler()?;
        let Some(item) = host.lease(id, 1) else {
            return Ok(false);
        };
        let token = item.completion_token;
        let Some(Request::OrchestratorRequest(mut request)) = item.request else {
            bail!("expected workflow")
        };
        if request.requires_history_streaming {
            request.past_events = host
                .instance(id)
                .context("missing leased history")?
                .history
                .clone();
            request.requires_history_streaming = false;
        }
        let result = replay_turn(&request, token.clone())
            .and_then(|response| host.complete(response).map_err(|code| service(code).into()));
        if result.is_err() {
            let _ = host.abandon(&token);
        }
        result.map(|_| true)
    }
    fn entity_turn(&mut self) -> Result<bool> {
        let Some(item) = self.scheduler()?.lease_entity(1) else {
            return Ok(false);
        };
        let token = item.completion_token;
        let Some(Request::EntityRequestV2(request)) = item.request else {
            bail!("expected entity request")
        };
        let result = self
            .registry
            .as_ref()
            .context("missing registry")?
            .execute_v2(request, token.clone())
            .and_then(|response| {
                self.scheduler()?
                    .complete_entity(response)
                    .map_err(|code| service(code).into())
            });
        if result.is_err() {
            let _ = self.scheduler()?.abandon_entity(&token);
        }
        result.map(|_| true)
    }
    /// Advance a registered job until quiescent, including all activity
    /// completions. A continuous job or retry can stop at a durable timer.
    ///
    /// # Errors
    /// Rejects unrelated workflows and exhausted work budgets. Propagates
    /// scheduler and replay failures. Activity errors enter durable history.
    pub async fn drive(&mut self, id: &str, budget: usize) -> Result<()> {
        self.tasks()?;
        ensure!(
            self.scheduler()?.metadata(id).map_err(service)?.name == DRIVER,
            "expected an export driver"
        );
        for _ in 0..budget {
            if self.turn(id)? || self.entity_turn()? {
                continue;
            }
            let Some(item) = self.scheduler()?.lease_activity(1) else {
                return Ok(());
            };
            let token = item.completion_token;
            let Some(Request::ActivityRequest(request)) = item.request else {
                bail!("expected activity")
            };
            let mut response = ActivityResponse {
                completion_token: token.clone(),
                task_id: request.task_id,
                instance_id: request
                    .orchestration_instance
                    .map(|i| i.instance_id)
                    .unwrap_or_default(),
                ..Default::default()
            };
            let result = async {
                ensure!(
                    request.version.as_deref().unwrap_or_default().is_empty(),
                    "versioned export activity"
                );
                let input = serde_json::from_str(
                    request.input.as_deref().context("missing activity input")?,
                )?;
                self.activity(&request.name, input).await
            }
            .await;
            match result {
                Ok(output) => response.result = Some(output.to_string()),
                Err(error) => {
                    response.failure_details =
                        Some(crate::failure_properties::from_error(&error, |_| {
                            Default::default()
                        }))
                }
            }
            if let Err(code) = self.scheduler()?.complete_activity(response) {
                let _ = self.scheduler()?.abandon_activity(&token);
                return Err(service(code).into());
            }
        }
        bail!("local export work budget exhausted")
    }
}

impl ExportBackend for LocalExports {
    async fn start_export(&mut self, request: CreateInstanceRequest) -> Result<String> {
        self.tasks()?;
        ensure!(
            request.name == OP && request.version.as_deref().unwrap_or_default().is_empty(),
            "expected an unversioned export operation"
        );
        let id = request.instance_id.clone();
        self.scheduler()?.start(request).map_err(service)?;
        Ok(id)
    }
    async fn wait_export(&mut self, id: &str, timeout: Duration) -> Result<OrchestrationState> {
        ensure!(!timeout.is_zero(), "operation timeout must be positive");
        self.tasks()?;
        let initial = self.scheduler()?.metadata(id).map_err(service)?;
        ensure!(
            matches!(initial.name.as_str(), OP | DRIVER),
            "not an export workflow"
        );
        if initial.orchestration_status().is_complete() {
            return Ok(initial);
        }
        // The management workflow makes a single entity call. Create queues
        // one additional Run signal. Settle that before returning to the client.
        self.turn(id)?;
        if initial.name == OP {
            self.entity_turn()?;
            self.entity_turn()?;
            self.turn(id)?;
        }
        let state = self.scheduler()?.metadata(id).map_err(service)?;
        ensure!(
            state.orchestration_status().is_complete(),
            "local export has outstanding work"
        );
        Ok(state)
    }
    async fn read_export(&mut self, id: &EntityId) -> Result<Option<EntityMetadata>> {
        Ok(self.scheduler()?.get_entity(id, true))
    }
    async fn query_exports(
        &mut self,
        request: QueryEntitiesRequest,
    ) -> Result<QueryEntitiesResponse> {
        self.scheduler()?.query_entities(request)
    }
    async fn signal_export(&mut self, _: &EntityId, _: &str, _: Option<Value>) -> Result<()> {
        bail!("Python signals require the Python local archive client")
    }
    async fn terminate_export(&mut self, id: &str, output: Option<Value>) -> Result<()> {
        let host = self.scheduler()?;
        ensure!(
            host.metadata(id).map_err(service)?.name == DRIVER,
            "not an export driver"
        );
        host.terminate(id, output.map(|v| v.to_string()), true)
            .map_err(service)?;
        Ok(())
    }
    async fn purge_export(&mut self, id: &str) -> Result<()> {
        let host = self.scheduler()?;
        ensure!(
            host.metadata(id).map_err(service)?.name == DRIVER,
            "not an export driver"
        );
        host.purge(id).map_err(service)?;
        Ok(())
    }
}

/// Schedule the Go sample's known sources on an explicitly isolated hub.
/// Append each intended ID before awaiting acceptance so even a dropped
/// scheduling future leaves the caller able to clean up an ambiguous start.
/// The callback returns the accepted instance ID, as Client::schedule does.
///
/// # Errors
/// Stops on an invalid scenario, rejected start or inconsistent receipt.
pub async fn schedule_sources(
    scenario: &str,
    count: usize,
    attempted: &mut Vec<String>,
    mut schedule: impl AsyncFnMut(CreateInstanceRequest) -> Result<String>,
) -> Result<()> {
    ensure!(
        !scenario.is_empty()
            && scenario
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid export scenario"
    );
    for index in 0..count {
        let id = format!(
            "sample-exporthistory-{scenario}-{}",
            uuid::Uuid::new_v4().simple()
        );
        let mut request = crate::start_request(
            &id,
            "ExportHistoryKnownSource",
            None,
            Some(json!({"scenario":scenario,"index":index})),
        )?;
        request.tags.insert("sample".into(), "exporthistory".into());
        request.tags.insert("scenario".into(), scenario.into());
        attempted.push(id.clone());
        ensure!(
            schedule(request).await? == id,
            "unexpected sample source receipt"
        );
    }
    Ok(())
}
