// Port of durabletask-go/client/grpc_worker.go filter and completion handling.
use crate::{
    Client, Context, DeterministicMismatch,
    entity_dispatch::OperationFailure,
    replay::{decode, failure, replay},
    resilience::{StreamEnd, WorkerPolicy},
    streamed_history::{HeldLocks, UnreleasedLocks, WorkerLimits, fail_completion},
    wire::{orchestrator_action::OrchestratorActionType as Action, work_item::Request, *},
    worker_completion::{PANICKED, bounded_activity, failure as worker_failure, panicked_turn},
    worker_drain::{WorkerRun, worker_run},
    worker_filters::{REDELIVERY, Settlement, WorkerIo},
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::Value;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

// The same limit as WorkerOptions::rpc_ns.
const ACKNOWLEDGEMENT: Duration = Duration::from_secs(30);

// Microsoft durabletask-go/internal/helpers/worker.go. An empty list cannot
// distinguish an unrestricted subscription from a rejected kind.
pub(crate) const REJECT_ALL: &str = "\0__durabletask_reject_all__";

pub(crate) fn exact(value: &str) -> bool {
    !value.is_empty() && value.trim() == value && !value.contains(['*', '\0'])
}

/// A deterministic workflow and its activity handlers.
pub trait Workflow {
    /// Exact orchestration name.
    const NAME: &'static str;
    /// Version shared by the workflow and its activities.
    const VERSION: &'static str;
    /// An empty slice rejects all activities.
    const ACTIVITIES: &'static [&'static str];
    /// Replay only. Propagate context operations with ? and keep all I/O in activities.
    ///
    /// # Errors
    /// Propagate context errors so the worker can suspend or fail the turn.
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value>;
    /// Observe a new retry after the turn has passed replay checks.
    /// Keep this hook nonblocking. Redelivery as new work can repeat a metric.
    fn on_retry(&self, _metric: crate::retry_policy::RetryMetric) {}

    /// Execute a registered activity with at-least-once delivery.
    ///
    /// # Errors
    /// Return an error to report an activity failure to the scheduler.
    fn activity(&self, instance: &str, task_id: i32, name: &str, input: Value) -> Result<Value>;
}

/// The most recent acknowledged work item or workflow decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    /// The activity returned a result or failure.
    Activity,
    /// The workflow scheduled a durable timer.
    Timer,
    /// The workflow scheduled work.
    Scheduled,
    /// The workflow reached a terminal state.
    Completed,
    /// The workflow yielded without a new action.
    Waiting,
}

impl Client {
    /// Stop after acknowledging the current item when the callback returns false.
    ///
    /// # Errors
    /// Returns registration, replay, unsupported delivery and transport errors.
    pub async fn work<W: Workflow>(
        &mut self,
        worker_id: &str,
        w: &W,
        keep_running: impl FnMut(Progress) -> bool,
    ) -> Result<()> {
        self.work_with_policy(worker_id, w, WorkerPolicy::default(), keep_running)
            .await
    }

    /// Process one stream under the specified handshake and silence limits.
    /// The supervisor decides when to reconnect after a stream ends.
    ///
    /// # Errors
    /// Returns [`StreamEnd`] on idle timeout or closure. Also propagates
    /// registration, replay, unsupported delivery and RPC errors.
    pub async fn work_with_policy<W: Workflow>(
        &mut self,
        worker_id: &str,
        w: &W,
        policy: WorkerPolicy,
        keep_running: impl FnMut(Progress) -> bool,
    ) -> Result<()> {
        self.work_with_control(worker_id, w, policy, None, worker_run().0, keep_running)
            .await
    }

    /// Drain admitted work on stop. Passing limits opts into history streaming
    /// and bounds the final completion. None retains inline delivery.
    ///
    /// # Errors
    /// Returns registration, history, replay or transport errors. A failed
    /// acknowledgement has unknown outcome and is never retried here.
    pub async fn work_with_control<W: Workflow>(
        &mut self,
        worker_id: &str,
        w: &W,
        policy: WorkerPolicy,
        limits: Option<WorkerLimits>,
        run: WorkerRun,
        mut keep_running: impl FnMut(Progress) -> bool,
    ) -> Result<()> {
        let mut saw_message = false;
        run.run(
            self,
            async |client| {
                client
                    .open_worker::<W>(worker_id, policy, limits.is_some())
                    .await
            },
            async |stream| {
                let item = receive(policy, stream.message())
                    .await?
                    .ok_or_else(|| StreamEnd::classify(saw_message, false))?;
                saw_message = true;
                Ok(item)
            },
            async |client, item| {
                let progress = client.settle_worker_item(w, item, policy, limits).await?;
                Ok(progress.is_none_or(&mut keep_running))
            },
            async |client, item| {
                if matches!(item.request, Some(Request::HealthPing(_))) {
                    return Ok(());
                }
                client.acknowledge(Settlement::Abandon(item)).await
            },
        )
        .await
    }

    /// Send one acknowledgement under the default limit of a worker call.
    async fn acknowledge(&mut self, reply: Settlement) -> Result<()> {
        tokio::time::timeout(ACKNOWLEDGEMENT, self.settle(reply))
            .await
            .map_err(|_| tonic::Status::deadline_exceeded("worker RPC timed out"))?
    }

    pub(crate) async fn abandon_received(&mut self, item: WorkItem) -> Result<()> {
        let completion_token = item.completion_token;
        match item.request.context("unknown work item")? {
            Request::HealthPing(_) => return Ok(()),
            Request::ActivityRequest(_) => {
                let req = self
                    .request(AbandonActivityTaskRequest { completion_token })
                    .await?;
                self.rpc.abandon_task_activity_work_item(req).await?;
            }
            Request::OrchestratorRequest(_) => {
                let req = self
                    .request(AbandonOrchestrationTaskRequest { completion_token })
                    .await?;
                self.rpc.abandon_task_orchestrator_work_item(req).await?;
            }
            Request::EntityRequest(_) | Request::EntityRequestV2(_) => {
                self.abandon_entity(completion_token).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn abandon_entity(&mut self, completion_token: String) -> Result<()> {
        let req = self
            .request(AbandonEntityTaskRequest { completion_token })
            .await?;
        self.rpc.abandon_task_entity_work_item(req).await?;
        Ok(())
    }

    async fn open_worker<W: Workflow>(
        &mut self,
        worker_id: &str,
        policy: WorkerPolicy,
        streaming: bool,
    ) -> Result<tonic::Streaming<WorkItem>> {
        let schedule = [
            crate::schedules::ScheduleOperation::NAME,
            crate::schedules::ScheduledTask::NAME,
        ]
        .contains(&W::NAME)
            && W::VERSION.is_empty()
            && W::ACTIVITIES.is_empty();
        ensure!(
            !worker_id.trim().is_empty() && exact(W::NAME) && (exact(W::VERSION) || schedule),
            "explicit worker, workflow name and version required"
        );

        for (index, name) in W::ACTIVITIES.iter().enumerate() {
            ensure!(
                exact(name)
                    && !W::ACTIVITIES[..index]
                        .iter()
                        .any(|prior| prior.eq_ignore_ascii_case(name)),
                "invalid or duplicate activity name"
            );
        }
        let mut filters = WorkItemFilters::from_registry(
            &[W::NAME],
            W::ACTIVITIES,
            &[],
            Some((crate::VersionMatch::Strict, Some(W::VERSION))),
        )?;
        let mut capabilities = Vec::new();
        if schedule {
            // No versions matches every version. The system workflow is explicitly unversioned.
            filters.orchestrations[0].versions.push(String::new());
            capabilities.push(WorkerCapability::ScheduledTasks as i32);
        }
        if streaming {
            capabilities.push(WorkerCapability::HistoryStreaming as i32);
        }
        if filters.activities.is_empty() {
            filters
                .activities
                .push(ActivityFilter::new(REJECT_ALL, &[]));
        }
        filters.entities.push(EntityFilter {
            name: REJECT_ALL.into(),
        });
        self.open_worker_stream(
            worker_id,
            policy,
            GetWorkItemsRequest {
                max_concurrent_orchestration_work_items: 1,
                max_concurrent_activity_work_items: 1,
                work_item_filters: Some(filters),
                capabilities,
                ..Default::default()
            },
        )
        .await
    }

    pub(crate) async fn open_worker_stream(
        &mut self,
        worker_id: &str,
        policy: WorkerPolicy,
        subscription: GetWorkItemsRequest,
    ) -> Result<tonic::Streaming<WorkItem>> {
        if let crate::Authentication::Scheduler(scheduler) = &self.auth {
            ensure!(
                scheduler.worker_id() == Some(worker_id),
                "scheduler worker ID mismatch"
            );
        }
        let handshake = async {
            let mut hello = self.request(()).await?;
            hello.set_timeout(policy.hello_timeout());
            self.rpc.hello(hello).await?;
            self.request(subscription).await
        };
        // The limit of tonic ends at the headers. This one also covers the body and the token.
        let mut req = tokio::time::timeout(policy.hello_timeout(), handshake)
            .await
            .map_err(|_| tonic::Status::unavailable("worker Hello timed out"))??;
        req.metadata_mut().insert("workerid", worker_id.parse()?);
        Ok(receive(policy, self.rpc.get_work_items(req))
            .await?
            .into_inner())
    }

    async fn prepare_turn<W: Workflow>(
        &mut self,
        w: &W,
        mut req: OrchestratorRequest,
        token: String,
        policy: WorkerPolicy,
        limits: Option<WorkerLimits>,
    ) -> Result<OrchestratorResponse> {
        if let Some(limits) = limits {
            req = self
                .prepare_orchestrator_request(req, limits, policy)
                .await?;
        } else {
            ensure!(
                !req.requires_history_streaming,
                "streaming history unsupported"
            );
        }
        let turn = self.tracer.begin_turn(&req);
        let trace = req.orchestration_trace_context.take();
        let completion = if let Some(mut rewrite) = crate::rewind::terminal_rewind::<W>(&req)? {
            rewrite.completion_token = token;
            rewrite.orchestration_trace_context = rewrite.orchestration_trace_context.or(trace);
            turn.annotate(&mut rewrite);
            // Rejected rewrites must never unlock the previous generation.
            limits
                .unwrap_or_default()
                .complete(rewrite, HeldLocks::default())?
        } else {
            let failed = OrchestratorResponse {
                instance_id: req.instance_id.clone(),
                completion_token: token.clone(),
                ..Default::default()
            };
            let locks = HeldLocks::capture(&req.past_events, &req.new_events);
            let result = turn.scope(|| catch_unwind(AssertUnwindSafe(|| replay(w, req, token))));
            let Ok(result) = result else {
                eprintln!("orchestration executor panicked; failing the instance");
                let failed = OrchestratorResponse {
                    orchestration_trace_context: trace,
                    ..failed
                };
                let mut completion = panicked_turn(failed, self.bounds(limits)?, locks)?;
                turn.annotate(&mut completion.response);
                turn.emit(&completion.response);
                return Ok(completion.response);
            };
            match (result, limits) {
                (Ok(mut response), limits) => {
                    if limits.is_some() {
                        response.orchestration_trace_context =
                            response.orchestration_trace_context.or(trace);
                    }
                    turn.annotate(&mut response);
                    self.bounds(limits)?.complete(response, locks)?
                }
                // Another delivery would meet the same history. Fail it, as Go does.
                (Err(error), limits) if error.is::<DeterministicMismatch>() => {
                    eprintln!("workflow history does not match the code; failing the instance");
                    let mut completion = fail_completion(
                        OrchestratorResponse {
                            orchestration_trace_context: trace,
                            ..failed
                        },
                        failure(error),
                        self.bounds(limits)?.completion_bytes(),
                        locks,
                    )?;
                    turn.annotate(&mut completion.response);
                    completion
                }
                (Err(error), _) => return Err(error),
            }
        };
        let response = completion.releasing_locks()?;
        turn.emit(&response);
        Ok(response)
    }

    /// The completion budget of the worker, within the send limit of the channel.
    fn bounds(&self, limits: Option<WorkerLimits>) -> Result<WorkerLimits> {
        let limits = limits.unwrap_or_default();
        Ok(match self.message_limits {
            Some((_, send)) if send != 0 && send < limits.completion_bytes() => {
                limits.with_completion_bytes(send)?
            }
            _ => limits,
        })
    }

    async fn settle_worker_item<W: Workflow>(
        &mut self,
        w: &W,
        item: WorkItem,
        policy: WorkerPolicy,
        limits: Option<WorkerLimits>,
    ) -> Result<Option<Progress>> {
        let token = item.completion_token;
        let progress = match item.request.context("unknown work item")? {
            Request::HealthPing(_) => return Ok(None),
            Request::OrchestratorRequest(req) => {
                let response = match self
                    .prepare_turn(w, req, token.clone(), policy, limits)
                    .await
                {
                    Ok(response) => response,
                    Err(error) => {
                        let release =
                            abandonment(token, Request::OrchestratorRequest(Default::default()));
                        // Only this instance is broken. Pace it and serve the others.
                        if let Some(locks) = error.downcast_ref::<UnreleasedLocks>() {
                            eprintln!("{locks}");
                            tokio::time::sleep(REDELIVERY).await;
                            self.acknowledge(release).await?;
                            return Ok(None);
                        }
                        self.acknowledge(release).await?;
                        return Err(error);
                    }
                };
                let progress = match response
                    .actions
                    .last()
                    .and_then(|a| a.orchestrator_action_type.as_ref())
                {
                    Some(Action::CompleteOrchestration(end))
                        if end.orchestration_status
                            == i32::from(OrchestrationStatus::ContinuedAsNew) =>
                    {
                        Progress::Scheduled
                    }
                    Some(Action::CompleteOrchestration(_)) => Progress::Completed,
                    Some(Action::CreateTimer(_)) => Progress::Timer,
                    Some(_) => Progress::Scheduled,
                    None => Progress::Waiting,
                };
                self.acknowledge(Settlement::Orchestration(response))
                    .await?;
                progress
            }
            Request::ActivityRequest(req) => {
                if req.orchestration_instance.is_none()
                    || !W::ACTIVITIES.contains(&req.name.as_str())
                    || req.version.as_deref() != Some(W::VERSION)
                {
                    self.acknowledge(abandonment(
                        token,
                        Request::ActivityRequest(Default::default()),
                    ))
                    .await?;
                    bail!("unregistered activity version")
                }
                let id = req
                    .orchestration_instance
                    .context("missing instance")?
                    .instance_id;
                let result = self.tracer.activity(
                    &id,
                    req.task_id,
                    &req.name,
                    req.parent_trace_context.as_ref(),
                    || {
                        let input = decode(req.input)?;
                        catch_unwind(AssertUnwindSafe(|| {
                            w.activity(&id, req.task_id, &req.name, input)
                        }))
                        .unwrap_or_else(|_| {
                            eprintln!("activity executor panicked; failing the activity");
                            let details = worker_failure("TaskActivityPanic", PANICKED[0]);
                            Err(OperationFailure(details).into())
                        })
                    },
                );
                let mut response = ActivityResponse {
                    instance_id: id,
                    task_id: req.task_id,
                    completion_token: token,
                    ..Default::default()
                };
                match result {
                    Ok(output) => response.result = Some(output.to_string()),
                    Err(error) => response.failure_details = Some(failure(error)),
                }
                let response = bounded_activity(response, self.bounds(limits)?.completion_bytes())?;
                self.acknowledge(Settlement::Activity(response)).await?;
                Progress::Activity
            }
            _ => {
                self.acknowledge(abandonment(
                    token,
                    Request::EntityRequest(Default::default()),
                ))
                .await?;
                bail!("unsupported entity")
            }
        };
        Ok(Some(progress))
    }
}

fn abandonment(completion_token: String, kind: Request) -> Settlement {
    Settlement::Abandon(WorkItem {
        completion_token,
        request: Some(kind),
    })
}

// Timing out always drops the stream. Never cancel a handler or acknowledgement.
pub(crate) async fn receive<T>(
    policy: WorkerPolicy,
    read: impl Future<Output = Result<T, tonic::Status>>,
) -> Result<T> {
    match policy.idle_timeout() {
        Some(limit) => Ok(tokio::time::timeout(limit, read)
            .await
            .map_err(|_| StreamEnd::SilentDisconnect)??),
        None => Ok(read.await?),
    }
}
