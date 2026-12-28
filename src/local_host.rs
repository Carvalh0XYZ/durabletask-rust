//! An isolated, single-threaded Durable Task host with a logical clock.
//!
//! Adapted from durabletask-go/internal/inmemory/{server,work,entity}.go
//! and durabletasktest (licenses/go.txt). Register workflows in the SDK's
//! [`crate::task_registry::TaskRegistry`], start instances and call
//! [`LocalHost::drive`] with its executor. Advance time explicitly or use
//! [`LocalHost::drive_virtual`] to skip idle time. Manual
//! leases use the same queues as dispatch. No network client is constructed.
//! This host has no background threads or persistence.

#[path = "local_host/dialer.rs"]
pub mod dialer;
#[path = "local_host/telemetry.rs"]
mod telemetry;

use super::{Instance, LIMIT, RewindStore, error, event, key, terminal, token};
use crate::{
    EntityId, HistoryError, HistoryQuery, HistorySnapshot, history_events, memory_query,
    streamed_history::{HeldLocks, WorkerLimits},
    task_registry::TaskExecutor,
    wire::{
        OrchestrationStatus as S, history_event::EventType as E,
        orchestrator_action::OrchestratorActionType as A,
        send_entity_message_action::EntityMessageType as M, work_item::Request, *,
    },
};
use prost::Message;
use prost_types::Timestamp;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use tonic::{Code, Status};
use uuid::Uuid;

fn execution_id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn start_of(i: &Instance) -> Option<&ExecutionStartedEvent> {
    i.history
        .iter()
        .chain(
            i.lease
                .iter()
                .flat_map(|l| l.events.iter().map(|d| &d.event)),
        )
        .chain(i.pending())
        .find_map(|e| match &e.event_type {
            Some(E::ExecutionStarted(start)) => Some(start),
            _ => None,
        })
}

fn check_size(request: &impl Message) -> Result<(), Code> {
    if request.encoded_len() > LIMIT {
        Err(Code::ResourceExhausted)
    } else {
        Ok(())
    }
}

fn valid_time(at: Timestamp) -> bool {
    (-62_135_596_800..=253_402_300_799).contains(&at.seconds)
        && (0..1_000_000_000).contains(&at.nanos)
}

fn service_event(e: &HistoryEvent) -> bool {
    !matches!(
        e.event_type,
        Some(
            E::OrchestratorStarted(_)
                | E::OrchestratorCompleted(_)
                | E::GenericEvent(_)
                | E::ExecutionRewound(_)
                | E::ExecutionTerminated(_)
                | E::ExecutionSuspended(_)
                | E::ExecutionResumed(_)
        )
    )
}

fn valid_entity(message: &SendEntityMessageAction) -> bool {
    let target = |id: &Option<String>| id.as_ref().is_some_and(|s| s.parse::<EntityId>().is_ok());
    match &message.entity_message_type {
        Some(M::EntityOperationCalled(c)) => {
            !c.operation.is_empty()
                && c.scheduled_time.is_none()
                && target(&c.target_instance_id)
                && Uuid::parse_str(&c.request_id).is_ok()
        }
        Some(M::EntityOperationSignaled(s)) => {
            !s.operation.is_empty()
                && s.scheduled_time.is_none_or(valid_time)
                && target(&s.target_instance_id)
                && Uuid::parse_str(&s.request_id).is_ok()
        }
        Some(M::EntityLockRequested(l)) => {
            !l.critical_section_id.is_empty()
                && !l.lock_set.is_empty()
                && l.lock_set
                    .iter()
                    .all(|s| s.parse::<EntityId>().is_ok_and(|id| id.to_string() == *s))
                && l.lock_set.windows(2).all(|p| p[0] < p[1])
        }
        Some(M::EntityUnlockSent(u)) => {
            !u.critical_section_id.is_empty() && target(&u.target_instance_id)
        }
        None => false,
    }
}

fn status(code: Code) -> Status {
    Status::new(code, "local scheduler operation failed")
}

/// Every host owns a separate store. The default clock starts at the Unix epoch.
#[derive(Default)]
pub struct LocalHost {
    store: RewindStore,
    telemetry: telemetry::Telemetry,
    now: Timestamp,
    // The original request in the store remains authoritative for completion.
    activity_streams: Vec<(u64, String)>,
    custom_status: HashMap<String, String>,
    entities: BTreeMap<String, Mailbox>,
    scheduled: Vec<(Timestamp, String, HistoryEvent)>,
    entity_limit: Option<usize>,
    warnings: Warnings,
    worker_limits: WorkerLimits,
    activity_limit: Option<usize>,
    changes: Option<tokio::sync::watch::Sender<()>>,
}

impl LocalHost {
    /// Take ownership of a local store and its logical time. Import a quiescent store.
    #[must_use]
    pub fn from_store(store: RewindStore, now: Timestamp) -> Self {
        Self {
            store,
            now,
            ..Default::default()
        }
    }

    /// Apply SDK history and orchestrator completion budgets to automatic dispatch.
    pub fn set_worker_limits(&mut self, limits: WorkerLimits) {
        self.worker_limits = limits;
    }

    /// Cap activity leases across all streams. Existing leases can finish.
    ///
    /// # Errors
    /// Rejects zero without changing the current limit.
    pub fn set_activity_limit(&mut self, limit: usize) -> Result<(), Code> {
        if limit == 0 {
            return Err(Code::InvalidArgument);
        }
        self.activity_limit = Some(limit);
        self.notify();
        Ok(())
    }

    /// Subscribe before trying to lease work. Changes are coalesced hints to
    /// retry dispatch, including when a failed completion frees a worker slot.
    pub fn subscribe_work(&mut self) -> tokio::sync::watch::Receiver<()> {
        self.changes
            .get_or_insert_with(|| tokio::sync::watch::channel(()).0)
            .subscribe()
    }

    fn notify(&self) {
        if let Some(changes) = &self.changes {
            changes.send_replace(());
        }
    }

    /// Inspect the current execution without advancing it.
    pub fn instance(&self, id: &str) -> Option<&Instance> {
        self.store.instances.get(id)
    }

    /// Inspect activity requests before lease-time execution ID rebinding.
    pub fn queued_activities(&self) -> &[ActivityRequest] {
        &self.store.queued
    }

    /// Schedule an instance and return its execution ID.
    ///
    /// # Errors
    /// Rejects oversized requests, invalid IDs, duplicate instances and reuse policies.
    pub fn start(&mut self, mut request: CreateInstanceRequest) -> Result<String, Code> {
        if self.telemetry.enabled() && request.parent_trace_context.is_none() {
            request.parent_trace_context = crate::tracing::SpanContext::current()
                .as_ref()
                .map(Into::into);
        }
        check_size(&request)?;
        if request
            .scheduled_start_timestamp
            .is_some_and(|t| !valid_time(t))
            || request.name.is_empty()
            || request.instance_id.is_empty()
            || request.instance_id.parse::<EntityId>().is_ok()
        {
            return Err(Code::InvalidArgument);
        }
        if request.orchestration_id_reuse_policy.is_some() {
            return Err(Code::Unimplemented);
        }
        let execution = execution_id();
        self.insert(
            request.instance_id,
            execution.clone(),
            ExecutionStartedEvent {
                name: request.name,
                version: request.version,
                input: request.input,
                scheduled_start_timestamp: request.scheduled_start_timestamp,
                tags: request.tags,
                parent_trace_context: request.parent_trace_context,
                ..Default::default()
            },
        )?;
        Ok(execution)
    }

    fn insert(
        &mut self,
        id: String,
        execution: String,
        mut start: ExecutionStartedEvent,
    ) -> Result<(), Code> {
        start.orchestration_instance = Some(OrchestrationInstance {
            instance_id: id.clone(),
            execution_id: Some(execution),
        });
        self.store.insert(start)?;
        if let Some(d) = self
            .store
            .instances
            .get_mut(&id)
            .and_then(|i| i.pending.first_mut())
        {
            d.event.timestamp = Some(self.now);
        }
        self.notify();
        Ok(())
    }

    /// Deliver one JSON event without running application code.
    ///
    /// # Errors
    /// Rejects missing instances, empty names and oversized messages.
    pub fn raise(&mut self, id: &str, name: &str, input: Option<Value>) -> Result<(), Code> {
        if name.is_empty() {
            return Err(Code::InvalidArgument);
        }
        let request = RaiseEventRequest {
            instance_id: id.into(),
            name: name.into(),
            input: input.map(|v| v.to_string()),
        };
        check_size(&request)?;
        self.instance(id).ok_or(Code::NotFound)?;
        self.store.deliver(
            id,
            event(
                E::EventRaised(EventRaisedEvent {
                    name: request.name,
                    input: request.input,
                }),
                self.now,
            ),
        );
        self.notify();
        Ok(())
    }

    /// Move the clock forward, delivering due timers in deadline order.
    ///
    /// # Errors
    /// Rejects timestamps outside the protobuf range and backwards movement.
    pub fn advance_to(&mut self, at: Timestamp) -> Result<(), Code> {
        if key(at) < key(self.now) || !valid_time(at) {
            return Err(Code::InvalidArgument);
        }
        self.now = at;
        self.release_due_signals();
        for i in self.store.instances.values_mut() {
            i.fire_due(at);
        }
        self.notify();
        Ok(())
    }

    /// Pause a pending or running instance. External events can still arrive.
    ///
    /// # Errors
    /// Rejects missing and terminal instances.
    pub fn suspend(&mut self, id: &str) -> Result<(), Code> {
        let i = self.store.instances.get_mut(id).ok_or(Code::NotFound)?;
        if terminal(i.status) {
            return Err(Code::FailedPrecondition);
        }
        if i.status != S::Suspended {
            i.status = S::Suspended;
            i.pending
                .push(event(E::ExecutionSuspended(Default::default()), self.now).into());
        }
        Ok(())
    }

    /// Resume the instance without bypassing its scheduled start.
    ///
    /// # Errors
    /// Rejects missing and terminal instances.
    pub fn resume(&mut self, id: &str) -> Result<(), Code> {
        let i = self.store.instances.get_mut(id).ok_or(Code::NotFound)?;
        if terminal(i.status) {
            return Err(Code::FailedPrecondition);
        }
        if i.status == S::Suspended {
            i.status = if i.history.is_empty() {
                S::Pending
            } else {
                S::Running
            };
            i.pending
                .push(event(E::ExecutionResumed(Default::default()), self.now).into());
        }
        self.notify();
        Ok(())
    }

    /// Stop an execution. An unleased first turn can terminate without dispatch.
    ///
    /// # Errors
    /// Returns [`Code::NotFound`] for an unknown instance.
    pub fn terminate(
        &mut self,
        id: &str,
        output: Option<String>,
        recursive: bool,
    ) -> Result<(), Code> {
        let i = self.instance(id).ok_or(Code::NotFound)?;
        if terminal(i.status) {
            return Ok(());
        }
        let stop = event(
            E::ExecutionTerminated(ExecutionTerminatedEvent {
                input: output.clone(),
                recurse: recursive,
            }),
            self.now,
        );
        if recursive {
            self.store
                .terminate_recursive(id, &stop, self.now, &mut HashSet::new());
        } else if i.history.is_empty() && i.lease.is_none() {
            let i = self.store.instances.get_mut(id).ok_or(Code::NotFound)?;
            let started = i
                .pending()
                .find(|e| matches!(e.event_type, Some(E::ExecutionStarted(_))))
                .cloned();
            if let Some(start) = started {
                i.history.push(start);
            }
            i.history.push(stop);
            self.store.finish(
                id,
                ExecutionCompletedEvent {
                    orchestration_status: S::Terminated.into(),
                    result: output,
                    failure_details: None,
                },
                self.now,
            );
        } else {
            self.store.deliver(id, stop);
        }
        self.notify();
        Ok(())
    }

    /// Delete a terminal instance and its undispatched work.
    ///
    /// # Errors
    /// Rejects unknown and unfinished instances.
    pub fn purge(&mut self, id: &str) -> Result<(), Code> {
        if !terminal(self.instance(id).ok_or(Code::NotFound)?.status) {
            return Err(Code::FailedPrecondition);
        }
        self.store.instances.remove(id);
        self.telemetry.forget(id);
        self.custom_status.remove(id);
        self.drop_queued(id);
        Ok(())
    }

    fn drop_queued(&mut self, id: &str) {
        self.store.queued.retain(|a| {
            a.orchestration_instance
                .as_ref()
                .is_none_or(|owner| owner.instance_id != id)
        });
    }

    /// Restart a terminal instance with its original input and a fresh execution.
    ///
    /// # Errors
    /// Rejects missing, unfinished or incomplete instance records.
    pub fn restart(&mut self, id: &str) -> Result<(), Code> {
        let mut start = start_of(self.instance(id).ok_or(Code::NotFound)?)
            .ok_or(Code::FailedPrecondition)?
            .clone();
        start.scheduled_start_timestamp = None;
        start.parent_instance = None;
        self.purge(id)?;
        self.insert(id.into(), execution_id(), start)
    }

    /// Stage a validated rewind of a failed execution.
    ///
    /// # Errors
    /// Propagates [`RewindStore::rewind`] validation failures.
    pub fn rewind(&mut self, id: &str, reason: &str) -> Result<(), Code> {
        let calls = self.outstanding_calls();
        self.store.rewind_with_calls(
            RewindInstanceRequest {
                instance_id: id.into(),
                reason: Some(reason.into()),
            },
            self.now,
            &calls,
        )?;
        self.notify();
        Ok(())
    }

    /// Restart under a fresh instance ID while retaining the original execution.
    ///
    /// # Errors
    /// Rejects missing, nonterminal or incomplete executions.
    pub fn restart_as_new(&mut self, id: &str) -> Result<String, Code> {
        let i = self.instance(id).ok_or(Code::NotFound)?;
        if !terminal(i.status) {
            return Err(Code::FailedPrecondition);
        }
        let mut start = start_of(i).ok_or(Code::FailedPrecondition)?.clone();
        start.parent_instance = None;
        start.scheduled_start_timestamp = None;
        let new_id = execution_id();
        self.insert(new_id.clone(), execution_id(), start)?;
        Ok(new_id)
    }

    /// Delete terminal members of an explicit batch. Ignore duplicate and absent IDs.
    ///
    /// # Errors
    /// Rejects empty IDs and batches outside the protocol range.
    pub fn purge_batch(&mut self, ids: &[&str]) -> Result<crate::PurgeResult, Code> {
        if !(1..=500).contains(&ids.len()) || ids.contains(&"") {
            return Err(Code::InvalidArgument);
        }
        let mut deleted = 0;
        for id in ids {
            if self.instance(id).is_some_and(|i| terminal(i.status)) {
                self.purge(id)?;
                deleted += 1;
            }
        }
        Ok(crate::PurgeResult {
            deleted_instance_count: deleted,
            is_complete: Some(true),
        })
    }

    /// Delete terminal instances within inclusive creation bounds.
    ///
    /// # Errors
    /// Rejects malformed timestamps and counts that cannot fit the wire response.
    pub fn purge_filtered(
        &mut self,
        filter: &crate::PurgeFilter,
    ) -> Result<crate::PurgeResult, Code> {
        if [filter.created_time_from, filter.created_time_to]
            .into_iter()
            .flatten()
            .any(|t| !valid_time(t))
        {
            return Err(Code::InvalidArgument);
        }
        let ids: Vec<_> = self
            .rows()
            .into_iter()
            .filter(|r| {
                let status = r.orchestration_status();
                terminal(status)
                    && (filter.runtime_status.is_empty() || filter.runtime_status.contains(&status))
                    && r.created_timestamp.is_some_and(|t| {
                        filter.created_time_from.is_none_or(|lo| key(lo) <= key(t))
                            && filter.created_time_to.is_none_or(|hi| key(t) <= key(hi))
                    })
            })
            .map(|row| row.instance_id)
            .collect();
        let deleted_instance_count = i32::try_from(ids.len()).map_err(|_| Code::OutOfRange)?;
        for id in ids {
            self.purge(&id)?;
        }
        Ok(crate::PurgeResult {
            deleted_instance_count,
            is_complete: Some(true),
        })
    }

    fn rows(&self) -> Vec<OrchestrationState> {
        self.store
            .instances
            .keys()
            .filter_map(|id| self.metadata(id).ok())
            .collect()
    }

    /// Fetch metadata, including during the first lease.
    ///
    /// # Errors
    /// Returns [`Code::NotFound`] for unknown instances.
    pub fn metadata(&self, id: &str) -> Result<OrchestrationState, Code> {
        let i = self.instance(id).ok_or(Code::NotFound)?;
        let start = start_of(i);
        let last = i.history.last().and_then(|e| e.timestamp);
        Ok(OrchestrationState {
            instance_id: id.into(),
            execution_id: i.identity.execution_id.clone(),
            orchestration_status: i.status.into(),
            name: start.map(|s| s.name.clone()).unwrap_or_default(),
            version: start.and_then(|s| s.version.clone()),
            input: start.and_then(|s| s.input.clone()),
            output: i.completion.as_ref().and_then(|c| c.result.clone()),
            failure_details: i
                .completion
                .as_ref()
                .and_then(|c| c.failure_details.clone()),
            scheduled_start_timestamp: start.and_then(|s| s.scheduled_start_timestamp),
            completed_timestamp: i.completed_at,
            created_timestamp: i
                .history
                .iter()
                .chain(
                    i.lease
                        .iter()
                        .flat_map(|l| l.events.iter().map(|d| &d.event)),
                )
                .chain(i.pending())
                .find(|e| matches!(e.event_type, Some(E::ExecutionStarted(_))))
                .and_then(|e| e.timestamp),
            last_updated_timestamp: last,
            custom_status: self.custom_status.get(id).cloned(),
            parent_instance_id: i
                .parent
                .as_ref()
                .and_then(|p| p.orchestration_instance.as_ref())
                .map(|o| o.instance_id.clone()),
            tags: start.map(|s| s.tags.clone()).unwrap_or_default(),
        })
    }

    /// List terminal IDs using the SDK completion cursor.
    ///
    /// # Errors
    /// Rejects malformed cursors or out-of-range cursor timestamps.
    pub fn list_instance_ids(
        &self,
        request: ListInstanceIdsRequest,
    ) -> anyhow::Result<ListInstanceIdsResponse> {
        memory_query::list_instance_ids(&self.rows(), request)
            .map_err(|e| crate::ClientError::service("list instance IDs", e))
    }

    /// Query current in-memory workflow states using SDK cursor semantics.
    ///
    /// # Errors
    /// Rejects unsupported task hub filters and malformed cursors.
    pub fn query(&self, request: QueryInstancesRequest) -> anyhow::Result<QueryInstancesResponse> {
        memory_query::query_instances(&self.rows(), request)
            .map_err(|e| crate::ClientError::service("query instances", e))
    }

    /// Send protobuf history chunks in order. Public service requests see
    /// current history even for an old execution ID. Worker reads require a match.
    ///
    /// # Errors
    /// Returns [`Code::NotFound`] for missing worker history, [`Code::ResourceExhausted`]
    /// for an oversized event, or the receiver's error.
    pub fn stream_history(
        &self,
        request: &StreamInstanceHistoryRequest,
        mut send: impl FnMut(HistoryChunk) -> Result<(), Code>,
    ) -> Result<(), Code> {
        let Some(i) = self.instance(&request.instance_id) else {
            return if request.for_work_item_processing {
                Err(Code::NotFound)
            } else {
                Ok(())
            };
        };
        if request.for_work_item_processing
            && request
                .execution_id
                .as_deref()
                .is_some_and(|id| id != i.execution())
        {
            return Err(Code::NotFound);
        }
        let mut chunk = HistoryChunk::default();
        let mut size = 0;
        for e in &i.history {
            let bytes = prost::encoding::message::encoded_len(1, e);
            if bytes > LIMIT {
                return Err(Code::ResourceExhausted);
            }
            if size + bytes > LIMIT {
                send(std::mem::take(&mut chunk))?;
                size = 0;
            }
            chunk.events.push(e.clone());
            size += bytes;
        }
        if !chunk.events.is_empty() {
            send(chunk)?;
        }
        Ok(())
    }

    /// Read an identity-checked, bounded snapshot through the SDK query.
    ///
    /// # Errors
    /// Returns [`HistoryError`] for invalid IDs, exceeded limits or mismatched executions.
    pub fn history(&self, id: &str, query: &HistoryQuery) -> Result<HistorySnapshot, HistoryError> {
        query.request(id)?;
        let records = self.instance(id).into_iter().flat_map(|i| i.history.iter());
        if records
            .clone()
            .any(|e| prost::encoding::message::encoded_len(1, e) > LIMIT)
        {
            return Err(HistoryError::LimitExceeded);
        }
        query.collect(records.map(|e| HistoryChunk {
            events: vec![e.clone()],
        }))
    }

    /// Validate the entire bounded snapshot before invoking the first visitor.
    ///
    /// # Errors
    /// Propagates [`Self::history`] errors without invoking the visitor.
    pub fn visit_history(
        &self,
        id: &str,
        query: &HistoryQuery,
        visit: impl FnMut(&HistoryEvent),
    ) -> Result<(), HistoryError> {
        self.history(id, query)?.events.iter().for_each(visit);
        Ok(())
    }

    /// Lease a specific ready turn on a caller-supplied stream.
    pub fn lease(&mut self, id: &str, stream: u64) -> Option<WorkItem> {
        let i = self.instance(id)?;
        if i.status == S::Suspended
            && !i
                .pending()
                .any(|e| matches!(e.event_type, Some(E::ExecutionTerminated(_))))
        {
            return None;
        }
        if i.history.is_empty()
            && start_of(i)
                .and_then(|s| s.scheduled_start_timestamp)
                .is_some_and(|at| key(at) > key(self.now))
        {
            return None;
        }
        self.store.lease(id, stream, 0, self.now)
    }

    /// Put an uncommitted turn back ahead of deliveries received during its lease.
    ///
    /// # Errors
    /// Returns [`Code::NotFound`] for stale tokens.
    pub fn abandon(&mut self, token: &str) -> Result<(), Code> {
        self.store.abandon(token)?;
        self.notify();
        Ok(())
    }

    /// Claim the oldest runnable activity. The wire request reports the current
    /// execution but the lease remains tied to the execution that scheduled it.
    pub fn lease_activity(&mut self, stream: u64) -> Option<WorkItem> {
        if self
            .activity_limit
            .is_some_and(|limit| self.store.in_flight.len() >= limit)
        {
            return None;
        }
        while !self.store.queued.is_empty() {
            let original = self.store.queued.remove(0);
            let Some(i) = original
                .orchestration_instance
                .as_ref()
                .and_then(|o| self.instance(&o.instance_id))
            else {
                continue;
            };
            if terminal(i.status) {
                continue;
            }
            let mut request = original.clone();
            request.orchestration_instance = Some(i.identity.clone());
            let key = token();
            self.store.in_flight.insert(key.clone(), original);
            self.activity_streams.push((stream, key.clone()));
            return Some(WorkItem {
                request: Some(Request::ActivityRequest(request)),
                completion_token: key,
            });
        }
        None
    }

    /// Settle an activity once. Superseded results cannot reach the new execution.
    ///
    /// # Errors
    /// Rejects unknown tokens and oversized responses.
    pub fn complete_activity(&mut self, response: ActivityResponse) -> Result<(), Code> {
        check_size(&response)?;
        let key = response.completion_token.clone();
        self.store.complete_activity(response, self.now)?;
        self.activity_streams.retain(|(_, t)| t != &key);
        self.notify();
        Ok(())
    }

    /// Redeliver an activity only while its instance is live.
    ///
    /// # Errors
    /// Returns [`Code::NotFound`] for an unknown token.
    pub fn abandon_activity(&mut self, token: &str) -> Result<(), Code> {
        let request = self.store.in_flight.remove(token).ok_or(Code::NotFound)?;
        self.activity_streams.retain(|(_, t)| t != token);
        if let Some(owner) = &request.orchestration_instance
            && self
                .instance(&owner.instance_id)
                .is_some_and(|i| !terminal(i.status) && i.identity == *owner)
        {
            self.store.queued.insert(0, request);
        }
        self.notify();
        Ok(())
    }

    /// Release all unsettled leases on one stream, preserving queue order.
    pub fn close_stream(&mut self, stream: u64) {
        for mailbox in self.entities.values_mut() {
            if mailbox.lease.as_ref().is_some_and(|l| l.stream == stream) {
                mailbox.abandon();
            }
        }
        let turns: Vec<_> = self
            .store
            .instances
            .values()
            .filter_map(|i| {
                i.lease
                    .as_ref()
                    .filter(|l| l.stream == stream)
                    .map(|l| l.token.clone())
            })
            .collect();
        for t in turns {
            let _ = self.abandon(&t);
        }
        let work: Vec<_> = self
            .activity_streams
            .iter()
            .rev()
            .filter(|(s, _)| *s == stream)
            .map(|(_, t)| t.clone())
            .collect();
        for t in work {
            let _ = self.abandon_activity(&t);
        }
        self.notify();
    }

    /// Accept a leased turn. Validate the entire action list before dispatch.
    ///
    /// # Errors
    /// Rejects stale tokens, invalid counts, conflicting identities and invalid
    /// responses. Unsupported durable effects fail the instance without dispatch.
    pub fn complete(&mut self, response: OrchestratorResponse) -> Result<(), Code> {
        let instance = self.store.leased(&response.completion_token)?;
        let id = instance.identity.instance_id.clone();
        if !response.instance_id.is_empty() && response.instance_id != id {
            return Err(Code::InvalidArgument);
        }
        check_size(&response)?;
        if response.requires_history {
            return self.abandon(&response.completion_token);
        }
        if instance.lease.as_ref().is_some_and(|lease| lease.rewrite) {
            if let Some(A::RewindOrchestration(rewrite)) = response
                .actions
                .first()
                .and_then(|a| a.orchestrator_action_type.as_ref())
                && entity_records(&instance.history).ne(entity_records(&rewrite.new_history))
            {
                return Err(Code::InvalidArgument);
            }
            let old = instance.identity.clone();
            let calls = self.outstanding_calls();
            self.store.replace_with_calls(response, self.now, &calls)?;
            let new = self.store.instances[&id].identity.clone();
            if old != new {
                self.rebind(&old, &new);
            }
            self.notify();
            return Ok(());
        }
        let count = response
            .num_events_processed
            .map(usize::try_from)
            .transpose()
            .map_err(|_| Code::InvalidArgument)?;
        if let Some(count) = count {
            let lease = instance.lease.as_ref().ok_or(Code::NotFound)?;
            let mut service = lease.events.iter().filter(|d| service_event(&d.event));
            if (count == 0
                && service
                    .next()
                    .is_some_and(|d| matches!(d.event.event_type, Some(E::ExecutionStarted(_)))))
                || (count > 0 && service.nth(count - 1).is_none())
            {
                return Err(Code::InvalidArgument);
            }
        }
        let mut completed = false;
        let mut violation = None;
        for action in &response.actions {
            match &action.orchestrator_action_type {
                Some(A::CompleteOrchestration(end)) => {
                    let state =
                        S::try_from(end.orchestration_status).map_err(|_| Code::InvalidArgument)?;
                    if completed
                        || (!terminal(state) && state != S::ContinuedAsNew)
                        || end
                            .carryover_events
                            .iter()
                            .any(|e| !matches!(e.event_type, Some(E::EventRaised(_))))
                    {
                        return Err(Code::InvalidArgument);
                    }
                    completed = true;
                }
                Some(A::CreateTimer(timer)) => {
                    if !timer.fire_at.is_some_and(valid_time) {
                        return Err(Code::InvalidArgument);
                    }
                }
                Some(A::ScheduleTask(task)) if !task.name.is_empty() => (),
                Some(A::CreateSubOrchestration(child))
                    if !child.name.is_empty()
                        && !child.instance_id.is_empty()
                        && child.instance_id.parse::<EntityId>().is_err() => {}
                Some(A::SendEntityMessage(message)) if !valid_entity(message) => {
                    violation = Some("InvalidEntityMessage");
                    break;
                }
                Some(A::SendEntityMessage(_)) => {}
                Some(A::SendEvent(send))
                    if !send.name.is_empty()
                        && send.instance.as_ref().is_some_and(|t| {
                            !t.instance_id.is_empty() && !t.instance_id.starts_with('@')
                        }) => {}
                Some(A::RewindOrchestration(_)) | None => return Err(Code::InvalidArgument),
                _ => {
                    violation = Some("NotSupported");
                    break;
                }
            }
        }
        let i = self.store.instances.get_mut(&id).ok_or(Code::NotFound)?;
        let mut lease = i.lease.take().ok_or(Code::NotFound)?;
        if let Some(count) = count
            && let Some((split, _)) = lease
                .events
                .iter()
                .enumerate()
                .filter(|(_, d)| service_event(&d.event))
                .nth(count)
        {
            let mut rest = lease.events.split_off(split);
            rest.append(&mut i.pending);
            i.pending = rest;
        }
        i.history.extend(lease.events.into_iter().map(|d| d.event));
        if i.status == S::Pending {
            i.status = S::Running;
        }
        if let Some(value) = response.custom_status {
            self.custom_status.insert(id.clone(), value);
        } else {
            self.custom_status.remove(&id);
        }
        if let Some(reason) = violation {
            i.history.push(event(
                E::OrchestratorCompleted(Default::default()),
                self.now,
            ));
            self.finish(
                &id,
                ExecutionCompletedEvent {
                    orchestration_status: S::Failed.into(),
                    failure_details: Some(error(reason)),
                    result: None,
                },
            );
            self.notify();
            return Ok(());
        }
        let mut decision = None;
        for action in response.actions {
            let task = action.id;
            match action
                .orchestrator_action_type
                .ok_or(Code::InvalidArgument)?
            {
                A::ScheduleTask(call) => {
                    let owner = self.store.instances[&id].identity.clone();
                    if !completed {
                        self.store.queued.push(ActivityRequest {
                            name: call.name.clone(),
                            version: call.version.clone(),
                            input: call.input.clone(),
                            orchestration_instance: Some(owner),
                            task_id: task,
                            parent_trace_context: call.parent_trace_context.clone(),
                            tags: call.tags.clone(),
                            timestamp: Some(self.now),
                        });
                    }
                    self.record(
                        &id,
                        task,
                        E::TaskScheduled(TaskScheduledEvent {
                            name: call.name,
                            version: call.version,
                            input: call.input,
                            tags: call.tags,
                            parent_trace_context: call.parent_trace_context,
                        }),
                    );
                }
                A::CreateTimer(t) => {
                    self.record(
                        &id,
                        task,
                        E::TimerCreated(TimerCreatedEvent { fire_at: t.fire_at }),
                    );
                    if !completed {
                        let i = self.store.instances.get_mut(&id).ok_or(Code::NotFound)?;
                        i.timers
                            .push((task, t.fire_at.ok_or(Code::InvalidArgument)?));
                        i.fire_due(self.now);
                    }
                }
                A::SendEntityMessage(message) => self.enqueue_message(
                    &id,
                    task,
                    message.entity_message_type.ok_or(Code::InvalidArgument)?,
                ),
                A::SendEvent(send) => {
                    let target = send.instance.ok_or(Code::InvalidArgument)?;
                    self.record(
                        &id,
                        task,
                        E::EventSent(EventSentEvent {
                            instance_id: target.instance_id.clone(),
                            name: send.name.clone(),
                            input: send.data.clone(),
                        }),
                    );
                    if self
                        .instance(&target.instance_id)
                        .is_some_and(|i| target.execution_id.is_none() || i.identity == target)
                    {
                        self.store.deliver(
                            &target.instance_id,
                            event(
                                E::EventRaised(EventRaisedEvent {
                                    name: send.name,
                                    input: send.data,
                                }),
                                self.now,
                            ),
                        );
                    }
                }
                A::CreateSubOrchestration(child) => self.create_child(&id, task, child)?,
                A::CompleteOrchestration(end) => decision = Some(end),
                _ => unreachable!("action list validated before settlement"),
            }
        }
        self.record(&id, -1, E::OrchestratorCompleted(Default::default()));
        if let Some(end) = decision {
            if end.orchestration_status() == S::ContinuedAsNew {
                self.rollover(&id, end)?;
            } else {
                self.finish(
                    &id,
                    ExecutionCompletedEvent {
                        orchestration_status: end.orchestration_status,
                        result: end.result,
                        failure_details: end.failure_details,
                    },
                );
            }
        }
        self.notify();
        Ok(())
    }

    fn record(&mut self, id: &str, task: i32, kind: E) {
        let mut e = event(kind, self.now);
        e.event_id = task;
        self.store
            .instances
            .get_mut(id)
            .expect("settling a leased instance")
            .history
            .push(e);
    }

    fn finish(&mut self, id: &str, end: ExecutionCompletedEvent) {
        self.store.finish(id, end, self.now);
        self.drop_queued(id);
    }

    fn create_child(
        &mut self,
        id: &str,
        task: i32,
        child: CreateSubOrchestrationAction,
    ) -> Result<(), Code> {
        self.record(
            id,
            task,
            E::SubOrchestrationInstanceCreated(SubOrchestrationInstanceCreatedEvent {
                instance_id: child.instance_id.clone(),
                name: child.name.clone(),
                input: child.input.clone(),
                version: child.version.clone(),
                tags: child.tags.clone(),
                parent_trace_context: child.parent_trace_context.clone(),
            }),
        );
        if let Some(previous) = self.instance(&child.instance_id) {
            if !terminal(previous.status) {
                self.store.deliver(
                    id,
                    event(
                        E::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                            task_scheduled_id: task,
                            failure_details: Some(TaskFailureDetails {
                                error_message: format!(
                                    "orchestration instance {:?} already exists",
                                    child.instance_id
                                ),
                                ..error("OrchestrationAlreadyExists")
                            }),
                        }),
                        self.now,
                    ),
                );
                return Ok(());
            }
            self.purge(&child.instance_id)?;
        }
        let parent = &self.store.instances[id];
        let start = start_of(parent);
        let info = ParentInstanceInfo {
            task_scheduled_id: task,
            name: start.map(|s| s.name.clone()),
            version: start.and_then(|s| s.version.clone()),
            orchestration_instance: Some(parent.identity.clone()),
        };
        let stop = parent
            .history
            .iter()
            .chain(parent.pending())
            .find(|e| matches!(&e.event_type,Some(E::ExecutionTerminated(stop)) if stop.recurse))
            .cloned();
        let child_id = child.instance_id;
        self.insert(
            child_id.clone(),
            execution_id(),
            ExecutionStartedEvent {
                name: child.name,
                version: child.version,
                input: child.input,
                tags: child.tags,
                parent_trace_context: child.parent_trace_context,
                parent_instance: Some(info),
                ..Default::default()
            },
        )?;
        if let Some(stop) = stop {
            self.store
                .terminate_recursive(&child_id, &stop, self.now, &mut HashSet::new());
        }
        Ok(())
    }

    fn rollover(&mut self, id: &str, end: CompleteOrchestrationAction) -> Result<(), Code> {
        let i = self.store.instances.get_mut(id).ok_or(Code::NotFound)?;
        let mut start = start_of(i).ok_or(Code::FailedPrecondition)?.clone();
        i.identity.execution_id = Some(execution_id());
        start.orchestration_instance = Some(i.identity.clone());
        start.scheduled_start_timestamp = None;
        start.input = end.result;
        if let Some(version) = end.new_version {
            start.version = Some(version);
        }
        if !end.tags.is_empty() {
            start.tags = end.tags;
        }
        i.timers.clear();
        i.history.clear();
        let mut pending: Vec<super::Delivery> =
            vec![event(E::ExecutionStarted(start), self.now).into()];
        pending.extend(end.carryover_events.into_iter().map(super::Delivery::from));
        pending.extend(i.pending.drain(..).filter(|d| {
            matches!(
                d.event.event_type,
                Some(
                    E::EventRaised(_)
                        | E::ExecutionSuspended(_)
                        | E::ExecutionResumed(_)
                        | E::ExecutionTerminated(_)
                )
            )
        }));
        i.pending = pending;
        Ok(())
    }

    /// Run a leased activity outside the host borrow. Submit the returned
    /// response to complete_activity, or abandon the original lease on error.
    /// The registry handler may dispatch other work on the host while it runs.
    ///
    /// # Errors
    /// Rejects invalid activity envelopes and propagates executor errors.
    pub fn execute_activity(
        executor: &TaskExecutor<'_>,
        item: WorkItem,
    ) -> anyhow::Result<ActivityResponse> {
        let Some(Request::ActivityRequest(request)) = item.request else {
            anyhow::bail!("expected an activity lease")
        };
        anyhow::ensure!(
            !item.completion_token.is_empty(),
            "empty activity lease token"
        );
        execute_registered_activity(executor, request, item.completion_token)
    }

    fn next_deadline(&self) -> Option<Timestamp> {
        let timers = self
            .store
            .instances
            .values()
            .filter(|i| !terminal(i.status) && i.status != S::Suspended && i.lease.is_none())
            .flat_map(|i| {
                let start = if i.history.is_empty() {
                    start_of(i).and_then(|s| s.scheduled_start_timestamp)
                } else {
                    None
                };
                start.into_iter().chain(i.timers.iter().map(|(_, at)| *at))
            });
        timers
            .chain(self.scheduled.iter().map(|(at, _, _)| *at))
            .filter(|at| key(*at) > key(self.now))
            .min_by_key(|at| key(*at))
    }

    /// Drain runnable work first, advancing the logical clock to each next
    /// deadline only when idle. Waits without a scheduled wakeup stay pending.
    ///
    /// # Errors
    /// Propagates dispatch errors and invalid scheduled times.
    pub fn drive_virtual(
        &mut self,
        executor: &TaskExecutor<'_>,
        budget: usize,
    ) -> anyhow::Result<usize> {
        let mut count = 0;
        while count < budget {
            count += self.drive(executor, budget - count)?;
            if count == budget {
                break;
            }
            let Some(at) = self.next_deadline() else {
                break;
            };
            self.advance_to(at).map_err(status)?;
        }
        Ok(count)
    }

    /// Wait in logical time for the first settled turn or terminal state.
    /// A suspended instance with no history has not started.
    ///
    /// # Errors
    /// Reports an unknown ID, invalid deadline, exhausted work budget,
    /// dispatch error or deadline reached before the first turn.
    pub fn wait_for_start(
        &mut self,
        executor: &TaskExecutor<'_>,
        id: &str,
        deadline: Timestamp,
        mut budget: usize,
    ) -> Result<OrchestrationState, Code> {
        if !valid_time(deadline) || key(deadline) < key(self.now) {
            return Err(Code::InvalidArgument);
        }
        loop {
            let i = self.instance(id).ok_or(Code::NotFound)?;
            if terminal(i.status) || !i.history.is_empty() {
                return self.metadata(id);
            }
            if budget == 0 {
                return Err(Code::ResourceExhausted);
            }
            if self.drive(executor, 1).map_err(|e| {
                e.downcast_ref::<Status>()
                    .map_or(Code::Internal, Status::code)
            })? != 0
            {
                budget -= 1;
                continue;
            }
            // Rejecting an invalid delivery can finish an instance without a lease.
            if self.instance(id).is_some_and(|i| terminal(i.status)) {
                return self.metadata(id);
            }
            if let Some(at) = self.next_deadline().filter(|at| key(*at) <= key(deadline)) {
                self.advance_to(at)?;
            } else {
                self.advance_to(deadline)?;
                return Err(Code::DeadlineExceeded);
            }
        }
    }

    /// Dispatch up to `budget` ready work items through the SDK executor.
    /// Returns the number settled. A smaller count means no work is ready at
    /// this logical time. Manual leases remain outside this dispatch loop.
    ///
    /// # Errors
    /// Returns history, routing, replay and settlement errors. Rejected work
    /// is released for inspection or redelivery.
    pub fn drive(&mut self, executor: &TaskExecutor<'_>, budget: usize) -> anyhow::Result<usize> {
        let mut dispatched = 0;
        while dispatched < budget {
            let mut ids: Vec<_> = self.store.instances.keys().cloned().collect();
            ids.sort_unstable();
            let next = ids
                .iter()
                .find_map(|id| self.lease(id, 0))
                .or_else(|| self.lease_activity(0))
                .or_else(|| self.lease_entity(0))
                // Rejecting an oversized entity call can wake an orchestration.
                .or_else(|| ids.iter().find_map(|id| self.lease(id, 0)));
            let Some(item) = next else {
                break;
            };
            let token = item.completion_token;
            let request = item
                .request
                .ok_or_else(|| anyhow::anyhow!("empty local work item"))?;
            let result = match request {
                Request::OrchestratorRequest(req) => {
                    let result = self.dispatch_turn(executor, req, &token);
                    if result.is_err() {
                        let _ = self.abandon(&token);
                    }
                    result
                }
                Request::ActivityRequest(req) => {
                    let result = self
                        .registered_activity(executor, req, token.clone())
                        .and_then(|r| self.complete_activity(r).map_err(|c| status(c).into()));
                    if result.is_err() {
                        let _ = self.abandon_activity(&token);
                    }
                    result
                }
                Request::EntityRequestV2(req) => {
                    // Invalid envelopes can be abandoned. Once a valid batch
                    // enters the factory, fail it as a unit on setup or cleanup
                    // error so redelivery cannot repeat already executed work.
                    let result = req.into_batch().and_then(|(batch, routes)| {
                        let count = routes.len();
                        let delivery = self.telemetry.reserve_entity(&batch, &routes, &token)?;
                        let mut response = executor
                            .entities()
                            .execute_batch_traced(batch, routes, token.clone(), delivery.as_ref())
                            .unwrap_or_else(|error| {
                                let message = format!("{error:#}");
                                EntityBatchResult {
                                    completion_token: token.clone(),
                                    failure_details: Some(TaskFailureDetails {
                                        error_type: "EntityBatchFailure".into(),
                                        error_message: message[..message.floor_char_boundary(1024)]
                                            .into(),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                }
                            });
                        if delivery.is_some() {
                            bound_entity_result(&mut response, count, &mut self.warnings);
                        }
                        self.settle_entity(response, delivery)
                    });
                    if result.is_err() {
                        let _ = self.abandon_entity(&token);
                    }
                    result
                }
                _ => anyhow::bail!("unsupported local work item"),
            };
            result?;
            dispatched += 1;
        }
        Ok(dispatched)
    }

    fn dispatch_turn(
        &mut self,
        executor: &TaskExecutor<'_>,
        mut request: OrchestratorRequest,
        token: &str,
    ) -> anyhow::Result<()> {
        if request.requires_history_streaming {
            let read = StreamInstanceHistoryRequest {
                instance_id: request.instance_id.clone(),
                execution_id: request.execution_id.clone(),
                for_work_item_processing: true,
            };
            let limits = self.worker_limits;
            let mut bytes = limits.max_bytes();
            request.past_events.clear();
            self.stream_history(&read, |chunk| {
                if chunk.events.len() > limits.max_events() - request.past_events.len() {
                    return Err(Code::ResourceExhausted);
                }
                bytes = bytes
                    .checked_sub(chunk.encoded_len())
                    .ok_or(Code::ResourceExhausted)?;
                request
                    .past_events
                    .try_reserve(chunk.events.len())
                    .map_err(|_| Code::ResourceExhausted)?;
                request.past_events.extend(chunk.events);
                Ok(())
            })
            .map_err(status)?;
            request.requires_history_streaming = false;
        }
        let mut replacement = None;
        let rewind = history_events::try_rewind(&request);
        if self.telemetry.enabled() && matches!(rewind, Ok(None)) {
            return self.traced_turn(executor, request, token);
        }
        let locks = HeldLocks::capture(&request.past_events, &request.new_events);
        let mut response = match rewind {
            Ok(Some(mut rewrite)) => {
                if let Some(parents) = self.telemetry.rewrite(&request, &mut rewrite) {
                    replacement = Some((request.instance_id, request.execution_id, parents));
                }
                rewrite
            }
            Ok(None) => executor.orchestrate(request)?,
            Err(e)
                if e.downcast_ref::<crate::ClientError>()
                    == Some(&crate::ClientError::FeatureNotSupported) =>
            {
                OrchestratorResponse {
                    instance_id: request.instance_id,
                    actions: vec![OrchestratorAction {
                        id: -1,
                        orchestrator_action_type: Some(A::CompleteOrchestration(
                            CompleteOrchestrationAction {
                                orchestration_status: S::Failed.into(),
                                failure_details: Some(TaskFailureDetails {
                                    error_message: e.to_string(),
                                    ..error("UnsafeRewind")
                                }),
                                ..Default::default()
                            },
                        )),
                    }],
                    ..Default::default()
                }
            }
            Err(e) => return Err(e),
        };
        response.completion_token = token.into();
        let bounded = self.worker_limits.complete(response, locks)?;
        self.complete(bounded.releasing_locks()?).map_err(status)?;
        if let Some((id, old, parents)) = replacement {
            let current = &self.store.instances[&id].identity.execution_id;
            if current != &old {
                self.telemetry.replaced(id, current.clone(), parents);
            }
        }
        Ok(())
    }
}

fn execute_registered_activity(
    executor: &TaskExecutor<'_>,
    request: ActivityRequest,
    token: String,
) -> anyhow::Result<ActivityResponse> {
    let mut response = executor.activity(request)?;
    response.completion_token = token;
    if response.encoded_len() > WorkerLimits::default().completion_bytes() {
        response.result = None;
        response.failure_details = Some(TaskFailureDetails {
            error_message: "activity response exceeds worker completion bound".into(),
            ..error("ActivityResponseTooLarge")
        });
    }
    Ok(response)
}

fn entity_records(history: &[HistoryEvent]) -> impl Iterator<Item = &HistoryEvent> {
    history.iter().filter(|e| {
        matches!(
            e.event_type,
            Some(
                E::EntityOperationCalled(_)
                    | E::EntityOperationSignaled(_)
                    | E::EntityOperationCompleted(_)
                    | E::EntityOperationFailed(_)
                    | E::EntityLockRequested(_)
                    | E::EntityLockGranted(_)
                    | E::EntityUnlockSent(_)
            )
        )
    })
}

type WarningLogger = Box<dyn Fn(&str) + Send + Sync>;

#[derive(Default)]
struct Warnings {
    messages: Vec<String>,
    logger: Option<WarningLogger>,
}
impl Warnings {
    fn push(&mut self, message: String) {
        if let Some(log) = &self.logger {
            let line = format!("level=WARN msg={message:?}");
            // Diagnostics cannot roll back an accepted batch.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| log(&line)));
        }
        self.messages.push(message);
    }
}

/// Recover the durable failure returned by a replayed entity call.
/// An orchestration should propagate any other error, including suspension.
pub fn entity_call_failure(err: &anyhow::Error) -> Option<&TaskFailureDetails> {
    err.downcast_ref::<crate::entity_dispatch::OperationFailure>()
        .map(|e| &e.0)
}

#[derive(Clone, PartialEq)]
struct Owner {
    instance: OrchestrationInstance,
    section: String,
}
enum Incoming {
    Operation(Box<HistoryEvent>),
    Acquire(Owner, VecDeque<String>),
    Release(Owner),
}
struct EntityLease {
    stream: u64,
    token: String,
    events: Vec<HistoryEvent>,
}
#[derive(Default)]
struct Mailbox {
    state: Option<String>,
    modified: Timestamp,
    queue: VecDeque<Incoming>,
    owner: Option<Owner>,
    lease: Option<EntityLease>,
}

fn belongs(call: &EntityOperationCalledEvent, owner: &OrchestrationInstance) -> bool {
    call.parent_instance_id.as_ref() == Some(&owner.instance_id)
        && call.parent_execution_id == owner.execution_id
}

impl Mailbox {
    fn next(&self) -> Option<usize> {
        if self.lease.is_some() {
            return None;
        }
        self.queue.iter().position(|msg| match (&self.owner, msg) {
            (None, _) => true,
            (Some(owner), Incoming::Release(who)) => owner == who,
            (Some(owner), Incoming::Operation(e)) => {
                matches!(&e.event_type, Some(E::EntityOperationCalled(c)) if belongs(c, &owner.instance))
            }
            _ => false,
        })
    }
    fn abandon(&mut self) {
        if let Some(lease) = self.lease.take() {
            for e in lease.events.into_iter().rev() {
                self.queue.push_front(Incoming::Operation(Box::new(e)));
            }
        }
    }
    fn metadata(&self, id: &str, include_state: bool) -> EntityMetadata {
        EntityMetadata {
            instance_id: id.into(),
            last_modified_time: Some(self.modified),
            backlog_queue_size: i32::try_from(self.queue.len()).unwrap_or(i32::MAX),
            locked_by: self
                .owner
                .as_ref()
                .map(|who| who.instance.instance_id.clone()),
            serialized_state: if include_state {
                self.state.clone()
            } else {
                None
            },
        }
    }
}

fn envelope(id: &str, state: Option<String>) -> WorkItem {
    WorkItem {
        request: Some(Request::EntityRequestV2(EntityRequest {
            instance_id: id.into(),
            entity_state: state,
            ..Default::default()
        })),
        completion_token: token(),
    }
}
fn oversized(
    id: &str,
    operation: &str,
    input: &Option<String>,
    state: &Option<String>,
    needed: usize,
    limit: usize,
) -> String {
    format!(
        "operation {operation:?} on entity {id:?} has a {}-byte input and the entity has {} bytes of state, together they need a {needed}-byte work item, which exceeds the {limit}-byte entity work item limit",
        input.as_ref().map_or(0, String::len),
        state.as_ref().map_or(0, String::len)
    )
}
fn active(store: &RewindStore, owner: &Owner) -> bool {
    store
        .instances
        .get(&owner.instance.instance_id)
        .is_some_and(|i| !terminal(i.status) && i.identity == owner.instance)
}

impl LocalHost {
    /// Set the maximum encoded entity work item size for this host.
    ///
    /// # Errors
    /// Rejects zero and limits above the service maximum.
    pub fn set_entity_work_item_limit(&mut self, limit: usize) -> Result<(), Code> {
        if !(1..=LIMIT).contains(&limit) {
            return Err(Code::InvalidArgument);
        }
        self.entity_limit = Some(limit);
        Ok(())
    }

    /// Send each warning to a local diagnostic sink before adding it to the host report.
    pub fn set_warning_logger(&mut self, log: impl Fn(&str) + Send + Sync + 'static) {
        self.warnings.logger = Some(Box::new(log));
    }

    /// Disable external warning output. In-memory diagnostics remain available.
    pub fn clear_warning_logger(&mut self) {
        self.warnings.logger = None;
    }

    /// Drain service warnings, including dropped signals and skipped starts.
    pub fn take_warnings(&mut self) -> Vec<String> {
        std::mem::take(&mut self.warnings.messages)
    }

    /// Submit an immediate or scheduled operation. Omitted IDs receive a UUID.
    ///
    /// # Errors
    /// Rejects invalid requests and operations that cannot fit with current state.
    pub fn signal_entity(&mut self, req: SignalEntityRequest) -> anyhow::Result<()> {
        let invalid = |reason: String| {
            crate::ClientError::rpc("signal entity", Status::invalid_argument(reason), None)
        };
        let id = req
            .instance_id
            .parse::<EntityId>()
            .map_err(|_| invalid("invalid entity ID".into()))?
            .to_string();
        if req.name.is_empty() || req.scheduled_time.is_some_and(|t| !valid_time(t)) {
            return Err(invalid("invalid entity operation or schedule".into()));
        }
        let request_id = if req.request_id.is_empty() {
            token()
        } else {
            Uuid::parse_str(&req.request_id)
                .map_err(|_| invalid("invalid entity request ID".into()))?;
            req.request_id
        };
        let signal = EntityOperationSignaledEvent {
            request_id,
            operation: req.name,
            input: req.input,
            scheduled_time: req.scheduled_time,
            ..Default::default()
        };
        let state = self.entities.get(&id).and_then(|m| m.state.clone());
        let needed = envelope(&id, state.clone()).encoded_len()
            + 10
            + prost::encoding::message::encoded_len(
                4,
                &event(E::EntityOperationSignaled(signal.clone()), self.now),
            );
        let limit = self.entity_limit.unwrap_or(LIMIT);
        if needed > limit {
            return Err(invalid(oversized(
                &id,
                &signal.operation,
                &signal.input,
                &state,
                needed,
                limit,
            )));
        }
        self.enqueue_signal(id, signal);
        self.notify();
        Ok(())
    }

    /// Return committed metadata only if durable state exists.
    pub fn get_entity(&self, id: &EntityId, include_state: bool) -> Option<EntityMetadata> {
        let key = id.to_string();
        self.entities
            .get(&key)
            .filter(|m| m.state.is_some())
            .map(|m| m.metadata(&key, include_state))
    }

    /// Query the local store with SDK pagination and time filters.
    ///
    /// # Errors
    /// Rejects invalid cursors and responses over the SDK limit.
    pub fn query_entities(
        &self,
        mut request: QueryEntitiesRequest,
    ) -> anyhow::Result<QueryEntitiesResponse> {
        if let Some(prefix) = request
            .query
            .as_mut()
            .and_then(|q| q.instance_id_starts_with.as_mut())
            && !prefix.is_empty()
            && !prefix.starts_with('@')
        {
            prefix.insert(0, '@');
        }
        let rows = self
            .entities
            .iter()
            .map(|(id, m)| m.metadata(id, true))
            .collect::<Vec<_>>();
        memory_query::query_entities(&rows, request)
            .map_err(|e| crate::ClientError::service("query entities", e))
    }

    /// Release orphaned execution locks and remove only idle stateless mailboxes.
    ///
    /// # Errors
    /// This local operation has one page and rejects nonempty cursors.
    pub fn clean_entity_storage(
        &mut self,
        request: CleanEntityStorageRequest,
    ) -> Result<CleanEntityStorageResponse, Code> {
        if request.continuation_token.is_some_and(|s| !s.is_empty()) {
            return Err(Code::InvalidArgument);
        }
        let mut result = CleanEntityStorageResponse::default();
        if request.release_orphaned_locks {
            for m in self.entities.values_mut() {
                if m.owner
                    .as_ref()
                    .is_some_and(|who| !active(&self.store, who))
                {
                    m.owner = None;
                    result.orphaned_locks_released += 1;
                }
            }
            self.pump_controls();
            self.notify();
        }
        if request.remove_empty_entities {
            self.entities.retain(|_, m| {
                let keep = m.state.is_some()
                    || m.lease.is_some()
                    || m.owner.is_some()
                    || !m.queue.is_empty();
                if !keep {
                    result.empty_entities_removed += 1;
                }
                keep
            });
        }
        Ok(result)
    }

    fn enqueue(&mut self, id: String, msg: Incoming) {
        self.entities
            .entry(id)
            .or_insert_with(|| Mailbox {
                modified: self.now,
                ..Default::default()
            })
            .queue
            .push_back(msg);
    }
    fn enqueue_signal(&mut self, id: String, mut signal: EntityOperationSignaledEvent) {
        signal.target_instance_id = None;
        let at = signal.scheduled_time;
        let e = event(E::EntityOperationSignaled(signal), self.now);
        if let Some(at) = at
            && key(at) > key(self.now)
        {
            self.scheduled.push((at, id, e));
        } else {
            self.enqueue(id, Incoming::Operation(Box::new(e)));
        }
    }
    fn release_due_signals(&mut self) {
        self.scheduled.sort_by_key(|(at, _, _)| key(*at));
        let n = self
            .scheduled
            .partition_point(|(at, _, _)| key(*at) <= key(self.now));
        let due: Vec<_> = self.scheduled.drain(..n).collect();
        for (_, id, e) in due {
            self.enqueue(id, Incoming::Operation(Box::new(e)));
        }
    }

    fn enqueue_message(&mut self, id: &str, task: i32, message: M) {
        let instance = self.store.instances[id].identity.clone();
        let target = |id: &Option<String>| {
            id.as_deref()
                .unwrap()
                .parse::<EntityId>()
                .unwrap()
                .to_string()
        };
        match message {
            M::EntityOperationCalled(mut call) => {
                self.record(id, task, E::EntityOperationCalled(call.clone()));
                let dest = target(&call.target_instance_id);
                call.target_instance_id = None;
                call.parent_instance_id = Some(instance.instance_id);
                call.parent_execution_id = instance.execution_id;
                self.enqueue(
                    dest,
                    Incoming::Operation(Box::new(event(E::EntityOperationCalled(call), self.now))),
                );
            }
            M::EntityOperationSignaled(signal) => {
                self.record(id, task, E::EntityOperationSignaled(signal.clone()));
                self.enqueue_signal(target(&signal.target_instance_id), signal);
            }
            M::EntityLockRequested(lock) => {
                self.record(id, task, E::EntityLockRequested(lock.clone()));
                let mut keys = VecDeque::from(lock.lock_set);
                let first = keys.pop_front().expect("validated nonempty lock set");
                self.enqueue(
                    first,
                    Incoming::Acquire(
                        Owner {
                            instance,
                            section: lock.critical_section_id,
                        },
                        keys,
                    ),
                );
            }
            M::EntityUnlockSent(unlock) => {
                self.record(id, task, E::EntityUnlockSent(unlock.clone()));
                self.enqueue(
                    target(&unlock.target_instance_id),
                    Incoming::Release(Owner {
                        instance,
                        section: unlock.critical_section_id,
                    }),
                );
            }
        }
        self.pump_controls();
    }

    // A control message may forward a lock to the next mailbox. Consume it
    // only after all earlier eligible operations have settled.
    fn pump_controls(&mut self) {
        loop {
            let next = self.entities.iter_mut().find_map(|(_, m)| {
                let pos = m.next()?;
                if matches!(m.queue[pos], Incoming::Operation(_)) {
                    return None;
                }
                Some((m.queue.remove(pos)?, m))
            });
            let Some((msg, m)) = next else { break };
            match msg {
                Incoming::Release(who) => {
                    if m.owner.as_ref() == Some(&who) {
                        m.owner = None;
                    }
                }
                Incoming::Acquire(who, mut keys) => {
                    if !active(&self.store, &who) {
                        continue;
                    }
                    m.owner = Some(who.clone());
                    if let Some(id) = keys.pop_front() {
                        self.enqueue(id, Incoming::Acquire(who, keys));
                    } else {
                        self.store.deliver(
                            &who.instance.instance_id,
                            event(
                                E::EntityLockGranted(EntityLockGrantedEvent {
                                    critical_section_id: who.section,
                                }),
                                self.now,
                            ),
                        );
                    }
                }
                Incoming::Operation(_) => unreachable!(),
            }
        }
    }

    fn outstanding_calls(&self) -> HashSet<(String, String, String)> {
        self.entities
            .values()
            .flat_map(|m| {
                m.queue
                    .iter()
                    .filter_map(|msg| match msg {
                        Incoming::Operation(e) => Some(e.as_ref()),
                        _ => None,
                    })
                    .chain(m.lease.iter().flat_map(|l| l.events.iter()))
            })
            .filter_map(|e| match &e.event_type {
                Some(E::EntityOperationCalled(c)) => Some((
                    c.parent_instance_id.clone()?,
                    c.parent_execution_id.clone()?,
                    c.request_id.clone(),
                )),
                _ => None,
            })
            .collect()
    }

    fn rebind(&mut self, old: &OrchestrationInstance, new: &OrchestrationInstance) {
        let update = |who: &mut Owner| {
            if &who.instance == old {
                who.instance = new.clone();
            }
        };
        let redirect = |e: &mut HistoryEvent| {
            if let Some(E::EntityOperationCalled(call)) = &mut e.event_type
                && belongs(call, old)
            {
                call.parent_execution_id.clone_from(&new.execution_id);
            }
        };
        for m in self.entities.values_mut() {
            if let Some(owner) = &mut m.owner {
                update(owner);
            }
            for msg in &mut m.queue {
                match msg {
                    Incoming::Operation(e) => redirect(e),
                    Incoming::Acquire(who, _) | Incoming::Release(who) => update(who),
                }
            }
            if let Some(lease) = &mut m.lease {
                for e in &mut lease.events {
                    redirect(e);
                }
            }
        }
    }

    /// Lease a bounded V2 batch. A locked entity dispatches only owner calls.
    pub fn lease_entity(&mut self, stream: u64) -> Option<WorkItem> {
        let limit = self.entity_limit.unwrap_or(LIMIT);
        loop {
            self.pump_controls();
            let (id, m) = self.entities.iter_mut().find(|(_, m)| m.next().is_some())?;
            let mut item = envelope(id, m.state.clone());
            // Reserve space for growth of both protobuf length prefixes.
            let mut used = item.encoded_len() + 10;
            let Some(Request::EntityRequestV2(req)) = &mut item.request else {
                unreachable!()
            };
            while let Some(pos) = m.next() {
                let Incoming::Operation(e) = &m.queue[pos] else {
                    break;
                };
                let size = prost::encoding::message::encoded_len(4, e.as_ref());
                if used + size > limit && !req.operation_requests.is_empty() {
                    break;
                }
                let Some(Incoming::Operation(e)) = m.queue.remove(pos) else {
                    unreachable!()
                };
                if used + size > limit {
                    match e.event_type {
                        Some(E::EntityOperationSignaled(s)) => {
                            let reason =
                                oversized(id, &s.operation, &s.input, &m.state, used + size, limit);
                            self.warnings
                                .push(format!("dropped entity signal {}: {reason}", s.request_id));
                        }
                        Some(E::EntityOperationCalled(c)) => {
                            let failure = TaskFailureDetails {
                                error_message: oversized(
                                    id,
                                    &c.operation,
                                    &c.input,
                                    &m.state,
                                    used + size,
                                    limit,
                                ),
                                ..error("EntityOperationTooLarge")
                            };
                            self.store
                                .respond(&c, event(failed_call(&c, failure), self.now));
                        }
                        _ => unreachable!(),
                    }
                    continue;
                }
                used += size;
                req.operation_requests.push(*e);
            }
            if req.operation_requests.is_empty() {
                continue;
            }
            m.lease = Some(EntityLease {
                stream,
                token: item.completion_token.clone(),
                events: req.operation_requests.clone(),
            });
            return Some(item);
        }
    }

    /// Release an entity lease without changing state or losing later arrivals.
    ///
    /// # Errors
    /// Rejects stale tokens.
    pub fn abandon_entity(&mut self, token: &str) -> Result<(), Code> {
        let m = self
            .entities
            .values_mut()
            .find(|m| m.lease.as_ref().is_some_and(|l| l.token == token))
            .ok_or(Code::NotFound)?;
        m.abandon();
        self.notify();
        Ok(())
    }

    /// Apply one V2 completion. Call destinations come only from the lease.
    ///
    /// # Errors
    /// Rejects stale tokens, malformed results and unsupported extended sessions.
    pub fn complete_entity(&mut self, mut result: EntityBatchResult) -> Result<(), Code> {
        use operation_action::OperationActionType as Action;
        use operation_result::ResultType as Outcome;
        let (id, m) = self
            .entities
            .iter_mut()
            .find(|(_, m)| {
                m.lease
                    .as_ref()
                    .is_some_and(|l| l.token == result.completion_token)
            })
            .ok_or(Code::NotFound)?;
        if result.requires_state || result.completion_count != 0 {
            return Err(Code::Unimplemented);
        }
        let lease = m.lease.as_ref().ok_or(Code::NotFound)?;
        bound_entity_result(&mut result, lease.events.len(), &mut self.warnings);
        if result.failure_details.is_none() {
            if result.results.len() > lease.events.len() {
                return Err(Code::InvalidArgument);
            }
            for (idx, e) in lease.events.iter().enumerate() {
                if matches!(e.event_type, Some(E::EntityOperationCalled(_)))
                    && !matches!(
                        result.results.get(idx).and_then(|r| r.result_type.as_ref()),
                        Some(
                            Outcome::Success(_)
                                | Outcome::Failure(OperationResultFailure {
                                    failure_details: Some(_),
                                    ..
                                })
                        )
                    )
                {
                    return Err(Code::InvalidArgument);
                }
            }
            for action in &result.actions {
                match &action.operation_action_type {
                    Some(Action::SendSignal(s))
                        if !s.name.is_empty()
                            && s.instance_id.parse::<EntityId>().is_ok()
                            && s.scheduled_time.is_none_or(valid_time) => {}
                    Some(Action::StartNewOrchestration(s))
                        if !s.name.is_empty()
                            && !s.instance_id.starts_with('@')
                            && s.scheduled_time.is_none_or(valid_time) => {}
                    _ => return Err(Code::InvalidArgument),
                }
            }
        }
        let id = id.clone();
        let lease = m.lease.take().ok_or(Code::NotFound)?;
        if let Some(failure) = result.failure_details {
            let mut first = None;
            for e in lease.events {
                match e.event_type {
                    Some(E::EntityOperationSignaled(s)) => {
                        let reason = match &first {
                            None => {
                                first = Some(s.request_id.clone());
                                failure.error_message.clone()
                            }
                            Some(previous) => {
                                format!("same batch failure as dropped entity signal {previous}")
                            }
                        };
                        self.warnings.push(format!(
                            "dropped entity signal {}: operation {:?} on entity {id:?}: {reason}",
                            s.request_id, s.operation
                        ));
                    }
                    Some(E::EntityOperationCalled(c)) => self
                        .store
                        .respond(&c, event(failed_call(&c, failure.clone()), self.now)),
                    _ => unreachable!(),
                }
            }
        } else {
            m.state = result.entity_state;
            m.modified = self.now;
            for (e, r) in lease.events.into_iter().zip(result.results) {
                let Some(E::EntityOperationCalled(c)) = e.event_type else {
                    continue;
                };
                let response = match r.result_type {
                    Some(Outcome::Success(ok)) => {
                        E::EntityOperationCompleted(EntityOperationCompletedEvent {
                            request_id: c.request_id.clone(),
                            output: ok.result,
                        })
                    }
                    Some(Outcome::Failure(err)) => {
                        failed_call(&c, err.failure_details.expect("validated call failure"))
                    }
                    None => unreachable!(),
                };
                self.store.respond(&c, event(response, self.now));
            }
            for action in result.actions {
                match action
                    .operation_action_type
                    .expect("validated entity action")
                {
                    Action::SendSignal(s) => self.enqueue_signal(
                        s.instance_id
                            .parse::<EntityId>()
                            .expect("validated entity target")
                            .to_string(),
                        EntityOperationSignaledEvent {
                            operation: s.name,
                            request_id: token(),
                            input: s.input,
                            scheduled_time: s.scheduled_time,
                            ..Default::default()
                        },
                    ),
                    Action::StartNewOrchestration(start) => {
                        let dest = if start.instance_id.is_empty() {
                            execution_id()
                        } else {
                            start.instance_id
                        };
                        if let Some(state) = self.instance(&dest).map(|i| i.status) {
                            if !terminal(state) {
                                self.warnings.push(format!(
                                    "skipped orchestration {:?} started by entity {id:?}: instance {dest:?} is already {state:?}",
                                    start.name
                                ));
                                continue;
                            }
                            self.purge(&dest)?;
                        }
                        self.insert(
                            dest,
                            execution_id(),
                            ExecutionStartedEvent {
                                name: start.name,
                                version: start.version,
                                input: start.input,
                                scheduled_start_timestamp: start.scheduled_time,
                                tags: start.tags,
                                parent_trace_context: start.parent_trace_context,
                                ..Default::default()
                            },
                        )?;
                    }
                }
            }
        }
        self.pump_controls();
        self.notify();
        Ok(())
    }
}

fn failed_call(c: &EntityOperationCalledEvent, failure: TaskFailureDetails) -> E {
    E::EntityOperationFailed(EntityOperationFailedEvent {
        request_id: c.request_id.clone(),
        failure_details: Some(failure),
    })
}

fn bound_entity_result(result: &mut EntityBatchResult, count: usize, warnings: &mut Warnings) {
    if result.encoded_len() <= WorkerLimits::default().completion_bytes() {
        return;
    }
    warnings.push(format!("entity batch result exceeds worker completion bound, failing the calls and dropping the signals of {count} entity operations"));
    *result = EntityBatchResult {
        completion_token: std::mem::take(&mut result.completion_token),
        failure_details: Some(TaskFailureDetails {
            error_message: "entity batch result exceeds worker completion bound".into(),
            ..error("EntityResultTooLarge")
        }),
        ..Default::default()
    };
}
