//! Run the Go history export system tasks on one dedicated, opt-in stream.
//!
//! [`ExportHistoryWorker`] owns the `ExportJob` entity, its two workflows and
//! its two activities. It subscribes to those exact names without a version.
//! Other workers on the hub keep their own streams, names and versions.
//! Constructing it starts nothing. No other worker in this crate serves these tasks.
//!
//! The worker settles one item at a time. Run more workers, each with its own
//! client and worker ID, to export instances in parallel. The durable workflow
//! owns every retry. A failed activity therefore settles as a failure.
//!
//! # Examples
//!
//! ```no_run
//! use durabletask::{Client, HistoryQuery, worker_drain::worker_run,
//!     export_client::{storage::ExportSink, worker::ExportHistoryWorker}};
//! # async fn serve(client: &mut Client, sink: impl ExportSink) -> anyhow::Result<()> {
//! let mut worker = ExportHistoryWorker::new(sink, HistoryQuery::new("", 0, 0)?)?;
//! let (run, _stop) = worker_run();
//! worker.run(client, "exports", Default::default(), Default::default(), run, |_| true).await
//! # }
//! ```
// Adapted from Microsoft durabletask-go/exporthistory/{registration,activities}.go,
// client/grpc_worker_processor.go. See licenses/go.txt.

use super::{
    ExportWorker, entity,
    orchestration::{list_terminal_instances, replay_turn},
    storage::{EXPORT_INSTANCE_HISTORY_ACTIVITY, ExportRequest, ExportSink},
};
use crate::{
    Client, HistoryQuery, InstanceIdQuery,
    entity_dispatch::EntityRegistry,
    entity_worker::EntityWorker,
    failure_properties::from_error,
    replay::decode,
    resilience::{StreamEnd, WorkerPolicy},
    streamed_history::{HeldLocks, WorkerLimits},
    wire::{
        ActivityFilter, ActivityRequest, ActivityResponse, EntityFilter, GetWorkItemsRequest,
        OrchestrationFilter, OrchestratorRequest, OrchestratorResponse, TaskFailureDetails,
        WorkItem, WorkItemFilters, WorkerCapability, work_item::Request,
    },
    worker::receive,
    worker_drain::WorkerRun,
};
use anyhow::{Context as _, Error, Result, ensure};
use prost::Message;

/// The workflow that lists, exports and checkpoints one job generation.
pub const EXPORT_JOB_ORCHESTRATOR: &str = "ExportJobOrchestrator";
/// The workflow that forwards one client operation to the job entity.
pub const EXPORT_OPERATION_ORCHESTRATOR: &str = "ExecuteExportJobOperationOrchestrator";
/// The activity that reads one page of terminal instance IDs.
pub const LIST_TERMINAL_INSTANCES_ACTIVITY: &str = "ListTerminalInstancesActivity";

const ORCHESTRATORS: [&str; 2] = [EXPORT_JOB_ORCHESTRATOR, EXPORT_OPERATION_ORCHESTRATOR];
const ACTIVITIES: [&str; 2] = [
    LIST_TERMINAL_INSTANCES_ACTIVITY,
    EXPORT_INSTANCE_HISTORY_ACTIVITY,
];
// An empty version list matches every version. Ask for unversioned work only.
const UNVERSIONED: [&str; 1] = [""];

fn unversioned(version: Option<&str>) -> bool {
    version.unwrap_or_default().is_empty()
}

/// The kind of work item that the service has just acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExportProgress {
    /// A job entity batch, including one with failed operations.
    Entity,
    /// One workflow turn. The job can still have work left.
    Orchestration,
    /// A listing or an instance export, including a reported failure.
    Activity,
}

/// The Go export system tasks with a caller-authorized archive.
///
/// Do not run a Go or .NET export worker for the same tasks on that hub.
/// Management reads use the hub of the client passed to [`Self::run`].
pub struct ExportHistoryWorker<S> {
    entities: EntityWorker,
    sink: S,
    history: HistoryQuery,
}

impl<S: ExportSink> ExportHistoryWorker<S> {
    /// Register all five system tasks. `history` bounds each archived instance.
    ///
    /// The worker replaces the query's execution ID with the execution that it
    /// reads for each instance.
    ///
    /// Activity failures enter durable history with their full cause. Remove
    /// credentials and signed URLs from sink errors.
    ///
    /// # Errors
    /// Returns entity registration errors.
    pub fn new(sink: S, history: HistoryQuery) -> Result<Self> {
        let mut registry = EntityRegistry::default();
        entity::register(&mut registry)?;
        Ok(Self {
            entities: EntityWorker::new(registry)?,
            sink,
            history,
        })
    }

    fn subscription() -> GetWorkItemsRequest {
        GetWorkItemsRequest {
            max_concurrent_orchestration_work_items: 1,
            max_concurrent_activity_work_items: 1,
            max_concurrent_entity_work_items: 1,
            capabilities: vec![WorkerCapability::HistoryStreaming.into()],
            work_item_filters: Some(WorkItemFilters {
                orchestrations: ORCHESTRATORS
                    .map(|name| OrchestrationFilter::new(name, &UNVERSIONED))
                    .into(),
                activities: ACTIVITIES
                    .map(|name| ActivityFilter::new(name, &UNVERSIONED))
                    .into(),
                entities: vec![EntityFilter {
                    name: ExportWorker::Go.entity().into(),
                }],
            }),
        }
    }

    /// Serve one stream until stopped or until the callback returns false.
    ///
    /// The callback runs once after each confirmed completion. `limits` bounds
    /// streamed workflow history and every completion. To stop, call
    /// [`crate::worker_drain::WorkerHandle::stop`] and keep polling this future.
    /// The admitted item then finishes, including a running upload.
    ///
    /// # Errors
    /// Returns handshake, intake, invalid delivery, replay and settlement
    /// errors. A rejected delivery is abandoned once. A failed acknowledgement
    /// has an unknown outcome and is never settled again. The caller controls
    /// reconnection and backoff.
    pub async fn run(
        &mut self,
        client: &mut Client,
        worker_id: &str,
        policy: WorkerPolicy,
        limits: WorkerLimits,
        run: WorkerRun,
        mut keep_running: impl FnMut(ExportProgress) -> bool,
    ) -> Result<()> {
        // Channel recovery after failed management reads must not replace the
        // channel that settles this stream's leases.
        let mut source = client.clone();
        // Use concrete futures so a Send sink and callback give a Send worker.
        let mut intake = run.intake();
        let result = async {
            let open = async {
                ensure!(
                    !worker_id.trim().is_empty(),
                    "explicit export worker ID required"
                );
                client
                    .open_worker_stream(worker_id, policy, Self::subscription())
                    .await
            };
            let Some(mut stream) = intake.accept(open).await? else {
                return Ok(());
            };
            let mut saw_message = false;
            while let Some(delivery) = intake.accept(receive(policy, stream.message())).await? {
                let item = delivery.ok_or_else(|| StreamEnd::classify(saw_message, false))?;
                saw_message = true;
                if matches!(item.request, Some(Request::HealthPing(_))) {
                    continue;
                }
                ensure!(
                    !item.completion_token.is_empty(),
                    "missing completion token"
                );
                if intake.stopped() {
                    return client.abandon_received(item).await;
                }
                let progress = self
                    .settle(client, &mut source, item, policy, limits)
                    .await?;
                if !keep_running(progress) {
                    break;
                }
            }
            Ok(())
        }
        .await;
        run.finish(result)
    }

    async fn settle(
        &mut self,
        client: &mut Client,
        source: &mut Client,
        item: WorkItem,
        policy: WorkerPolicy,
        limits: WorkerLimits,
    ) -> Result<ExportProgress> {
        let token = item.completion_token;
        match item.request.context("unknown work item")? {
            Request::OrchestratorRequest(request) => {
                let response = match turn(client, request, token.clone(), policy, limits).await {
                    Ok(response) => response,
                    Err(error) => {
                        let kind = Request::OrchestratorRequest(Default::default());
                        return Err(reject(client, kind, token, error).await);
                    }
                };
                let request = client.request(response).await?;
                client
                    .rpc
                    .complete_orchestrator_task(request)
                    .await
                    .context("complete export workflow turn")?;
                Ok(ExportProgress::Orchestration)
            }
            Request::ActivityRequest(request) => {
                let owner = match route(&request) {
                    Ok(owner) => owner,
                    Err(error) => {
                        let kind = Request::ActivityRequest(Default::default());
                        return Err(reject(client, kind, token, error).await);
                    }
                };
                let mut response = ActivityResponse {
                    instance_id: owner,
                    task_id: request.task_id,
                    completion_token: token,
                    ..Default::default()
                };
                match self.execute(source, request).await {
                    Ok(output) => response.result = Some(output),
                    Err(error) => response.failure_details = Some(failure(&error)),
                }
                let response = bounded(response, limits.completion_bytes());
                let request = client.request(response).await?;
                client
                    .rpc
                    .complete_activity_task(request)
                    .await
                    .context("complete export activity")?;
                Ok(ExportProgress::Activity)
            }
            // The entity worker checks the name and rejects any other kind.
            request => {
                let item = WorkItem {
                    request: Some(request),
                    completion_token: token,
                };
                self.entities
                    .settle(client, item, limits.completion_bytes())
                    .await?;
                Ok(ExportProgress::Entity)
            }
        }
    }

    /// Run one routed activity. Its error becomes a durable activity failure.
    async fn execute(&mut self, source: &mut Client, request: ActivityRequest) -> Result<String> {
        let input = decode(request.input).context("invalid export activity input")?;
        if request.name == LIST_TERMINAL_INSTANCES_ACTIVITY {
            let page = list_terminal_instances(input, move |query: &InstanceIdQuery| {
                let query = query.clone();
                async move { source.list_instance_ids(&query).await }
            })
            .await?;
            return Ok(page.to_string());
        }
        let request: ExportRequest =
            serde_json::from_value(input).context("invalid export request")?;
        let result = request
            .execute(source, &mut self.sink, &self.history)
            .await?;
        Ok(serde_json::to_string(&result)?)
    }
}

/// Check the delivery against the registration, since the filter runs remotely.
fn route(request: &ActivityRequest) -> Result<String> {
    ensure!(
        ACTIVITIES.contains(&request.name.as_str()) && unversioned(request.version.as_deref()),
        "unregistered export activity delivery"
    );
    request
        .orchestration_instance
        .as_ref()
        .map(|owner| owner.instance_id.clone())
        .filter(|id| !id.is_empty())
        .context("export activity has no owner instance")
}

/// Return the lease through the RPC for its kind, then report the first cause.
async fn reject(client: &mut Client, kind: Request, token: String, cause: Error) -> Error {
    let item = WorkItem {
        request: Some(kind),
        completion_token: token,
    };
    match client.abandon_received(item).await {
        Ok(()) => cause,
        Err(error) => error.context(format!("cannot abandon rejected export work: {cause:#}")),
    }
}

async fn turn(
    client: &mut Client,
    request: OrchestratorRequest,
    token: String,
    policy: WorkerPolicy,
    limits: WorkerLimits,
) -> Result<OrchestratorResponse> {
    let request = client
        .prepare_orchestrator_request(request, limits, policy)
        .await?;
    let response = replay_turn(&request, token)?;
    // The export workflows never open a critical section.
    Ok(limits.complete(response, HeldLocks::default())?.response)
}

fn failure(error: &Error) -> TaskFailureDetails {
    let mut details = from_error(error, |_| Default::default());
    // The job's failure report keeps only this message. Include every cause.
    details.error_message = format!("{error:#}");
    details
}

/// Replace a completion that the service would refuse and then redeliver.
fn bounded(response: ActivityResponse, limit: usize) -> ActivityResponse {
    let size = response.encoded_len();
    if size <= limit {
        return response;
    }
    ActivityResponse {
        result: None,
        failure_details: Some(TaskFailureDetails {
            error_type: "ActivityResponseTooLarge".into(),
            error_message: format!(
                "Export activity completion of {size} bytes exceeds the worker limit of {limit} bytes. Reduce MaxInstancesPerBatch."
            ),
            is_non_retriable: true,
            ..Default::default()
        }),
        ..response
    }
}
