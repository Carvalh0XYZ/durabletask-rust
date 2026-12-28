//! In-memory orchestration recovery. The host supplies protobuf timestamps,
//! serializes access and passes leased work to the normal SDK worker.
#[path = "local_host.rs"]
pub mod local_host;
use crate::wire::{
    OrchestrationStatus as S, history_event::EventType as E,
    orchestrator_action::OrchestratorActionType as A, work_item::Request, *,
};
use prost::Message;
use prost_types::Timestamp;
use std::collections::{HashMap, HashSet};
use tonic::Code;
use uuid::Uuid;

const LIMIT: usize = 4 << 20;
fn token() -> String {
    Uuid::new_v4().to_string()
}
fn event(e: E, at: Timestamp) -> HistoryEvent {
    HistoryEvent {
        event_id: -1,
        timestamp: Some(at),
        event_type: Some(e),
    }
}
fn marker(at: Timestamp) -> HistoryEvent {
    event(E::OrchestratorStarted(Default::default()), at)
}
fn key(t: Timestamp) -> (i64, i32) {
    (t.seconds, t.nanos)
}
fn terminal(s: S) -> bool {
    matches!(s, S::Failed | S::Completed | S::Terminated | S::Canceled)
}
fn error(name: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: name.into(),
        is_non_retriable: true,
        ..Default::default()
    }
}
#[derive(Clone)]
struct Delivery {
    event: HistoryEvent,
    source: Option<OrchestrationInstance>,
}
impl From<HistoryEvent> for Delivery {
    fn from(event: HistoryEvent) -> Self {
        Self {
            event,
            source: None,
        }
    }
}
struct Lease {
    stream: u64,
    token: String,
    events: Vec<Delivery>,
    rewrite: bool,
}

#[derive(Default)]
pub struct Instance {
    identity: OrchestrationInstance,
    pub parent: Option<ParentInstanceInfo>,
    pub status: S,
    pub history: Vec<HistoryEvent>,
    pub completion: Option<ExecutionCompletedEvent>,
    pub completed_at: Option<Timestamp>,
    pub rewind: Option<ExecutionRewoundEvent>,
    rewound_at: Timestamp,
    pending: Vec<Delivery>,
    lease: Option<Lease>,
    timers: Vec<(i32, Timestamp)>,
}

impl Instance {
    pub fn execution(&self) -> &str {
        self.identity.execution_id.as_deref().unwrap_or_default()
    }
    pub fn pending(&self) -> impl Iterator<Item = &HistoryEvent> {
        self.pending.iter().map(|p| &p.event)
    }
    pub fn take_pending(&mut self) -> Vec<HistoryEvent> {
        self.pending.drain(..).map(|p| p.event).collect()
    }
    /// Stage a validated recursive rewind. Delivery still checks the envelope size.
    fn prepare(&mut self, rewind: ExecutionRewoundEvent, at: Timestamp) {
        self.status = S::Running;
        self.rewind = Some(rewind);
        self.rewound_at = at;
        self.completion = None;
        self.completed_at = None;
        self.timers.clear();
    }
    fn matches(&self, parent: &OrchestrationInstance, task: i32) -> bool {
        self.parent.as_ref().is_some_and(|p| {
            p.task_scheduled_id == task && p.orchestration_instance.as_ref() == Some(parent)
        })
    }
    fn retarget(&mut self, parent: ParentInstanceInfo) {
        if let Some(r) = &mut self.rewind {
            r.parent_execution_id = parent
                .orchestration_instance
                .as_ref()
                .and_then(|i| i.execution_id.clone())
        }
        for e in self
            .history
            .iter_mut()
            .chain(self.pending.iter_mut().map(|p| &mut p.event))
            .chain(
                self.lease
                    .iter_mut()
                    .flat_map(|l| l.events.iter_mut().map(|p| &mut p.event)),
            )
        {
            if let Some(E::ExecutionStarted(s)) = &mut e.event_type {
                s.parent_instance = Some(parent.clone());
            }
        }
        self.parent = Some(parent);
    }
    fn child_result(&self, task: i32) -> Delivery {
        let completed = self.completion.as_ref();
        let e = if self.status == S::Completed {
            E::SubOrchestrationInstanceCompleted(SubOrchestrationInstanceCompletedEvent {
                task_scheduled_id: task,
                result: completed.and_then(|c| c.result.clone()),
            })
        } else {
            E::SubOrchestrationInstanceFailed(SubOrchestrationInstanceFailedEvent {
                task_scheduled_id: task,
                failure_details: Some(
                    completed
                        .and_then(|c| c.failure_details.clone())
                        .unwrap_or_else(|| error(self.status.as_str_name())),
                ),
            })
        };
        Delivery {
            event: event(e, self.completed_at.unwrap_or_default()),
            source: Some(self.identity.clone()),
        }
    }
    fn envelope(&self, at: Timestamp) -> WorkItem {
        let mut req = OrchestratorRequest {
            instance_id: self.identity.instance_id.clone(),
            execution_id: self.identity.execution_id.clone(),
            entity_parameters: Some(OrchestratorEntityParameters {
                entity_message_reorder_window: Some(Default::default()),
            }),
            ..Default::default()
        };
        if let Some(r) = &self.rewind {
            req.new_events = vec![
                marker(at),
                event(E::ExecutionRewound(r.clone()), self.rewound_at),
            ]
        }
        WorkItem {
            request: Some(Request::OrchestratorRequest(req)),
            completion_token: token(),
        }
    }
    /// Deliver due timers in deadline order using the host's logical clock.
    pub fn fire_due(&mut self, at: Timestamp) {
        self.timers.sort_by_key(|(_, deadline)| key(*deadline));
        let n = self
            .timers
            .partition_point(|(_, deadline)| key(*deadline) <= key(at));
        for (timer_id, deadline) in self.timers.drain(..n) {
            self.pending.push(
                event(
                    E::TimerFired(TimerFiredEvent {
                        timer_id,
                        fire_at: Some(deadline),
                    }),
                    at,
                )
                .into(),
            );
        }
    }
}
#[derive(Default)]
pub struct RewindStore {
    pub instances: HashMap<String, Instance>,
    pub queued: Vec<ActivityRequest>,
    pub in_flight: HashMap<String, ActivityRequest>,
}

impl RewindStore {
    pub fn insert(&mut self, start: ExecutionStartedEvent) -> Result<(), Code> {
        let identity = start
            .orchestration_instance
            .clone()
            .ok_or(Code::InvalidArgument)?;
        if identity.instance_id.is_empty()
            || identity.execution_id.as_deref().is_none_or(str::is_empty)
        {
            return Err(Code::InvalidArgument);
        }
        if self.instances.contains_key(&identity.instance_id) {
            return Err(Code::AlreadyExists);
        }
        self.instances.insert(
            identity.instance_id.clone(),
            Instance {
                identity,
                parent: start.parent_instance.clone(),
                status: S::Pending,
                pending: vec![event(E::ExecutionStarted(start), Timestamp::default()).into()],
                ..Default::default()
            },
        );
        Ok(())
    }
    pub fn deliver(&mut self, id: &str, e: HistoryEvent) {
        if let Some(i) = self.instances.get_mut(id)
            && (!terminal(i.status) || i.status == S::Failed)
        {
            i.pending.push(e.into())
        }
    }
    pub fn respond(&mut self, call: &EntityOperationCalledEvent, result: HistoryEvent) {
        if let Some(id) = call.parent_instance_id.as_deref()
            && self
                .instances
                .get(id)
                .is_some_and(|i| i.identity.execution_id == call.parent_execution_id)
        {
            self.deliver(id, result)
        }
    }
    pub fn commit_pending(&mut self, id: &str) {
        if let Some(i) = self.instances.get_mut(id) {
            i.history.extend(i.pending.drain(..).map(|d| d.event));
            if i.status == S::Pending {
                i.status = S::Running
            }
        }
    }
    pub fn finish(&mut self, id: &str, completion: ExecutionCompletedEvent, at: Timestamp) {
        let Some(i) = self.instances.get_mut(id) else {
            return;
        };
        i.status = completion.orchestration_status();
        i.completed_at = Some(at);
        i.completion = Some(completion.clone());
        i.rewind = None;
        i.lease = None;
        i.timers.clear();
        i.history.push(event(E::ExecutionCompleted(completion), at));
        i.pending.retain(|d| {
            i.status == S::Failed
                && matches!(
                    d.event.event_type,
                    Some(
                        E::EventRaised(_)
                            | E::TaskCompleted(_)
                            | E::TaskFailed(_)
                            | E::TimerFired(_)
                            | E::SubOrchestrationInstanceCompleted(_)
                            | E::SubOrchestrationInstanceFailed(_)
                            | E::EntityOperationCompleted(_)
                            | E::EntityOperationFailed(_)
                    )
                )
        });
        if let Some(parent) = &i.parent
            && let Some(owner) = &parent.orchestration_instance
        {
            let owner = owner.clone();
            let result = i.child_result(parent.task_scheduled_id);
            if let Some(p) = self.instances.get_mut(&owner.instance_id)
                && p.identity == owner
                && (!terminal(p.status) || p.status == S::Failed)
            {
                p.pending.push(result)
            }
        }
    }
    fn reject(&mut self, id: &str, failure: TaskFailureDetails, at: Timestamp) {
        if let Some(i) = self.instances.get_mut(id)
            && let Some(n) = i
                .history
                .iter()
                .rposition(|e| matches!(e.event_type, Some(E::ExecutionCompleted(_))))
        {
            i.history.truncate(n)
        }
        self.finish(
            id,
            ExecutionCompletedEvent {
                orchestration_status: S::Failed.into(),
                failure_details: Some(failure),
                ..Default::default()
            },
            at,
        );
    }
    pub fn rewind(&mut self, req: RewindInstanceRequest, at: Timestamp) -> Result<(), Code> {
        self.rewind_with_calls(req, at, &HashSet::new())
    }
    fn rewind_with_calls(
        &mut self,
        req: RewindInstanceRequest,
        at: Timestamp,
        outstanding: &HashSet<(String, String, String)>,
    ) -> Result<(), Code> {
        let id = req.instance_id;
        let i = self.instances.get(&id).ok_or(Code::NotFound)?;
        if i.status != S::Failed {
            return Err(Code::FailedPrecondition);
        }
        let rewind = ExecutionRewoundEvent {
            reason: req.reason,
            ..Default::default()
        };
        let staged = Instance {
            identity: i.identity.clone(),
            rewind: Some(rewind.clone()),
            rewound_at: at,
            ..Default::default()
        };
        let mut item = staged.envelope(at);
        if let Some(Request::OrchestratorRequest(r)) = &mut item.request {
            r.requires_history_streaming = true
        }
        if item.encoded_len() > LIMIT {
            return Err(Code::InvalidArgument);
        }
        self.plan(i, &i.history, outstanding, &mut HashSet::new())?;
        self.instances.get_mut(&id).unwrap().prepare(rewind, at);
        Ok(())
    }
    /// A zero limit means unlimited orchestration leases on this stream.
    pub fn lease(
        &mut self,
        id: &str,
        stream: u64,
        limit: usize,
        at: Timestamp,
    ) -> Option<WorkItem> {
        if limit != 0
            && self
                .instances
                .values()
                .filter(|i| i.lease.as_ref().is_some_and(|l| l.stream == stream))
                .count()
                >= limit
        {
            return None;
        }
        let i = self.instances.get_mut(id)?;
        let rewrite = i.rewind.is_some();
        if i.lease.is_some() || terminal(i.status) || (!rewrite && i.pending.is_empty()) {
            return None;
        }
        let mut item = i.envelope(at);
        let Some(Request::OrchestratorRequest(r)) = &mut item.request else {
            unreachable!()
        };
        if !rewrite {
            if !matches!(
                i.pending[0].event.event_type,
                Some(E::OrchestratorStarted(_))
            ) {
                i.pending.insert(0, marker(at).into());
            }
            // Field 4 is new_events. Bound cloning even for a very large inbox.
            let mut size = r.encoded_len();
            for delivery in &i.pending {
                size += prost::encoding::message::encoded_len(4, &delivery.event);
                if size > LIMIT {
                    break;
                }
                r.new_events.push(delivery.event.clone());
            }
        }
        let split = !rewrite && r.new_events.len() < i.pending.len();
        if !i.history.is_empty() {
            if split {
                r.requires_history_streaming = true;
            } else {
                r.past_events = i.history.clone();
            }
        }
        if item.encoded_len() > LIMIT
            && let Some(Request::OrchestratorRequest(r)) = &mut item.request
            && !r.past_events.is_empty()
        {
            r.past_events.clear();
            r.requires_history_streaming = true;
        }
        // Include the outer protobuf length prefix and completion token.
        while item.encoded_len() > LIMIT {
            let Some(Request::OrchestratorRequest(r)) = &mut item.request else {
                unreachable!()
            };
            if rewrite || r.new_events.len() <= 2 {
                self.reject(id, error("OrchestrationWorkItemTooLarge"), at);
                return None;
            }
            r.new_events.pop();
        }
        let Some(Request::OrchestratorRequest(r)) = &item.request else {
            unreachable!()
        };
        if split && r.new_events.len() < 2 {
            self.reject(id, error("OrchestrationWorkItemTooLarge"), at);
            return None;
        }
        let events = if rewrite {
            vec![]
        } else {
            i.pending.drain(..r.new_events.len()).collect()
        };
        i.lease = Some(Lease {
            stream,
            token: item.completion_token.clone(),
            events,
            rewrite,
        });
        Some(item)
    }
    fn leased(&self, token: &str) -> Result<&Instance, Code> {
        self.instances
            .values()
            .find(|i| i.lease.as_ref().is_some_and(|l| l.token == token))
            .ok_or(Code::NotFound)
    }
    pub fn abandon(&mut self, token: &str) -> Result<(), Code> {
        let id = self.leased(token)?.identity.instance_id.clone();
        let i = self.instances.get_mut(&id).unwrap();
        let mut l = i.lease.take().unwrap();
        l.events.append(&mut i.pending);
        i.pending = l.events;
        Ok(())
    }
    pub fn commit_turn(&mut self, token: &str) -> Result<(), Code> {
        let i = self.leased(token)?;
        if i.lease.as_ref().unwrap().rewrite {
            return Err(Code::InvalidArgument);
        }
        let id = i.identity.instance_id.clone();
        let i = self.instances.get_mut(&id).unwrap();
        i.history
            .extend(i.lease.take().unwrap().events.into_iter().map(|d| d.event));
        i.status = S::Running;
        Ok(())
    }
    pub fn complete_activity(
        &mut self,
        response: ActivityResponse,
        at: Timestamp,
    ) -> Result<(), Code> {
        let a = self
            .in_flight
            .remove(&response.completion_token)
            .ok_or(Code::NotFound)?;
        if let Some(owner) = a.orchestration_instance
            && self
                .instances
                .get(&owner.instance_id)
                .is_some_and(|i| i.identity == owner)
        {
            let result = if let Some(f) = response.failure_details {
                E::TaskFailed(TaskFailedEvent {
                    task_scheduled_id: a.task_id,
                    failure_details: Some(f),
                })
            } else {
                E::TaskCompleted(TaskCompletedEvent {
                    task_scheduled_id: a.task_id,
                    result: response.result,
                })
            };
            self.deliver(&owner.instance_id, event(result, at));
        }
        Ok(())
    }
    // Capture provenance before changing the execution. A buffered success can
    // outlive both its child and a later reuse of that child's instance ID.
    fn plan(
        &self,
        i: &Instance,
        history: &[HistoryEvent],
        outstanding: &HashSet<(String, String, String)>,
        seen: &mut HashSet<String>,
    ) -> Result<Vec<Child>, Code> {
        if !history
            .iter()
            .any(|e| matches!(e.event_type, Some(E::ExecutionStarted(_))))
            || !seen.insert(i.identity.instance_id.clone())
        {
            return Err(Code::FailedPrecondition);
        }
        // Only the owning local host can vouch for a call it can redirect.
        // A standalone store still requires a retained response.
        let mut replies: HashSet<_> = history
            .iter()
            .chain(i.pending())
            .filter_map(|e| match &e.event_type {
                Some(E::EntityOperationCompleted(c)) => Some(c.request_id.as_str()),
                Some(E::EntityOperationFailed(c)) => Some(c.request_id.as_str()),
                _ => None,
            })
            .collect();
        replies.extend(
            outstanding
                .iter()
                .filter(|(id, execution, _)| {
                    id == &i.identity.instance_id && execution == i.execution()
                })
                .map(|(_, _, request)| request.as_str()),
        );
        for e in history {
            if let Some(E::EntityOperationCalled(call)) = &e.event_type
                && (call.request_id.is_empty() || !replies.remove(call.request_id.as_str()))
            {
                return Err(Code::FailedPrecondition);
            }
        }
        let completed: HashSet<_> = history
            .iter()
            .filter_map(|e| match &e.event_type {
                Some(E::SubOrchestrationInstanceCompleted(c)) => Some(c.task_scheduled_id),
                _ => None,
            })
            .collect();
        let failed: HashSet<_> = i
            .history
            .iter()
            .filter_map(|e| match &e.event_type {
                Some(E::SubOrchestrationInstanceFailed(c)) => Some(c.task_scheduled_id),
                _ => None,
            })
            .collect();
        let mut children = vec![];
        for e in history {
            let Some(E::SubOrchestrationInstanceCreated(created)) = &e.event_type else {
                continue;
            };
            let task = e.event_id;
            if completed.contains(&task) {
                continue;
            }
            if created.instance_id.is_empty() {
                return Err(Code::InvalidArgument);
            }
            let current = self.instances.get(&created.instance_id);
            let mut buffered = None;
            for (index, d) in i.pending.iter().enumerate() {
                let Some(source) = &d.source else { continue };
                if source.instance_id != created.instance_id {
                    continue;
                }
                match &d.event.event_type {
                    Some(E::SubOrchestrationInstanceCompleted(c))
                        if c.task_scheduled_id == task =>
                    {
                        buffered = Some((index, source.clone()));
                        break;
                    }
                    Some(E::SubOrchestrationInstanceFailed(c))
                        if c.task_scheduled_id == task
                            && !failed.contains(&task)
                            && buffered.is_none() =>
                    {
                        if current.is_some_and(|child| {
                            child.matches(&i.identity, task)
                                && (child.identity != *source
                                    || !terminal(child.status)
                                    || child.status == S::Completed)
                        }) {
                            continue;
                        }
                        buffered = Some((index, source.clone()));
                    }
                    _ => {}
                }
            }
            let retry = failed.contains(&task) && current.is_some_and(|c| c.status == S::Failed);
            if buffered.is_none()
                && let Some(c) = current
            {
                if !c.matches(&i.identity, task) {
                    return Err(Code::AlreadyExists);
                }
                if retry {
                    self.plan(c, &c.history, outstanding, seen)?;
                }
            }
            children.push(Child {
                task,
                created: created.clone(),
                buffered,
                retry,
            });
        }
        seen.remove(&i.identity.instance_id);
        Ok(children)
    }
    /// Invalid worker replies leave the lease intact. A collision discovered
    /// after dispatch instead completes the attempt with a retryable history.
    pub fn replace(&mut self, response: OrchestratorResponse, at: Timestamp) -> Result<(), Code> {
        self.replace_with_calls(response, at, &HashSet::new())
    }
    fn replace_with_calls(
        &mut self,
        response: OrchestratorResponse,
        at: Timestamp,
        outstanding: &HashSet<(String, String, String)>,
    ) -> Result<(), Code> {
        let i = self.leased(&response.completion_token)?;
        if !i.lease.as_ref().unwrap().rewrite || response.actions.len() != 1 {
            return Err(Code::InvalidArgument);
        }
        let old = i.identity.clone();
        let id = &old.instance_id;
        let mut actions = response.actions.into_iter();
        let mut history = match actions.next().unwrap().orchestrator_action_type {
            Some(A::RewindOrchestration(r)) => r.new_history,
            Some(A::CompleteOrchestration(c)) if c.orchestration_status() == S::Failed => {
                self.reject(
                    id,
                    c.failure_details
                        .unwrap_or_else(|| error("InvalidRewindState")),
                    at,
                );
                return Ok(());
            }
            _ => return Err(Code::InvalidArgument),
        };
        let mut start = None;
        for e in &mut history {
            match &mut e.event_type {
                Some(E::ExecutionStarted(s)) => {
                    if start.is_some() {
                        return Err(Code::InvalidArgument);
                    }
                    let identity = s
                        .orchestration_instance
                        .as_ref()
                        .ok_or(Code::InvalidArgument)?;
                    if identity.instance_id != *id
                        || identity.execution_id.as_deref().is_none_or(str::is_empty)
                        || identity == &old
                    {
                        return Err(Code::InvalidArgument);
                    }
                    s.parent_instance = i.parent.clone();
                    start = Some(s.clone());
                }
                Some(E::ExecutionCompleted(_)) => return Err(Code::InvalidArgument),
                Some(E::TimerCreated(t))
                    if t.fire_at.is_none_or(|v| {
                        !(-62135596800..=253402300799).contains(&v.seconds)
                            || !(0..1_000_000_000).contains(&v.nanos)
                    }) =>
                {
                    return Err(Code::InvalidArgument);
                }
                _ => {}
            }
        }
        let start = start.ok_or(Code::InvalidArgument)?;
        let children = match self.plan(i, &history, outstanding, &mut HashSet::new()) {
            Ok(plan) => plan,
            Err(code) => {
                self.reject(
                    id,
                    error(if code == Code::AlreadyExists {
                        "OrchestrationAlreadyExists"
                    } else {
                        "InvalidRewindState"
                    }),
                    at,
                );
                return Ok(());
            }
        };
        let i = self.instances.get_mut(id).unwrap();
        let reason = i.rewind.take().unwrap().reason;
        i.lease = None;
        i.identity = start.orchestration_instance.unwrap();
        i.history = history;
        let renewed = i.identity.clone();
        let stop = i
            .pending()
            .find(|e| matches!(&e.event_type,Some(E::ExecutionTerminated(t)) if t.recurse))
            .cloned();
        let retained = children
            .iter()
            .filter_map(|c| c.buffered.as_ref().map(|(index, _)| *index))
            .collect();
        self.reconcile(&old, retained);
        for child in children {
            let parent = ParentInstanceInfo {
                task_scheduled_id: child.task,
                name: Some(start.name.clone()),
                version: start.version.clone(),
                orchestration_instance: Some(renewed.clone()),
            };
            let child_id = child.created.instance_id.clone();
            if let Some((_, source)) = child.buffered {
                if let Some(c) = self.instances.get_mut(&child_id)
                    && c.identity == source
                    && c.matches(&old, child.task)
                {
                    c.retarget(parent)
                }
                continue;
            }
            if let Some(c) = self.instances.get_mut(&child_id) {
                c.retarget(parent);
                if child.retry {
                    c.prepare(
                        ExecutionRewoundEvent {
                            reason: reason.clone(),
                            parent_execution_id: renewed.execution_id.clone(),
                            ..Default::default()
                        },
                        at,
                    )
                } else if terminal(c.status) {
                    let result = c.child_result(child.task);
                    let p = self.instances.get_mut(id).unwrap();
                    let pos = p
                        .pending
                        .iter()
                        .position(|d| d.event.timestamp.map(key) > result.event.timestamp.map(key))
                        .unwrap_or(p.pending.len());
                    p.pending.insert(pos, result);
                }
            } else {
                let created = child.created;
                self.insert(ExecutionStartedEvent {
                    name: created.name,
                    version: created.version,
                    input: created.input,
                    tags: created.tags,
                    parent_trace_context: created.parent_trace_context,
                    parent_instance: Some(parent),
                    orchestration_instance: Some(OrchestrationInstance {
                        instance_id: child_id.clone(),
                        execution_id: Some(token()),
                    }),
                    ..Default::default()
                })?;
            }
            if let Some(stop) = &stop {
                self.terminate_recursive(&child_id, stop, at, &mut HashSet::from([id.clone()]));
            }
        }
        let i = self.instances.get_mut(id).unwrap();
        i.pending.insert(0, marker(at).into());
        i.fire_due(at);
        Ok(())
    }
    fn terminate_recursive(
        &mut self,
        id: &str,
        stop: &HistoryEvent,
        at: Timestamp,
        seen: &mut HashSet<String>,
    ) {
        let Some(E::ExecutionTerminated(t)) = &stop.event_type else {
            return;
        };
        let i = &self.instances[id];
        if terminal(i.status) || !seen.insert(id.to_owned()) {
            return;
        }
        let children: Vec<_> = i
            .history
            .iter()
            .filter_map(|e| {
                let Some(E::SubOrchestrationInstanceCreated(c)) = &e.event_type else {
                    return None;
                };
                let owner = self
                    .instances
                    .get(&c.instance_id)?
                    .parent
                    .as_ref()?
                    .orchestration_instance
                    .as_ref()?;
                (owner.instance_id == id).then(|| c.instance_id.clone())
            })
            .collect();
        for child in children {
            self.terminate_recursive(&child, stop, at, seen);
        }
        let i = self.instances.get_mut(id).unwrap();
        if i.history.is_empty() && i.lease.is_none() && !i.pending.is_empty() {
            if let Some(start) = i
                .pending
                .iter()
                .find(|d| matches!(d.event.event_type, Some(E::ExecutionStarted(_))))
            {
                i.history.push(start.event.clone());
            }
            i.history.push(stop.clone());
            self.finish(
                id,
                ExecutionCompletedEvent {
                    orchestration_status: S::Terminated.into(),
                    result: t.input.clone(),
                    ..Default::default()
                },
                at,
            );
        } else {
            self.deliver(id, stop.clone());
        }
    }
    fn reconcile(&mut self, old: &OrchestrationInstance, selected: HashSet<usize>) {
        let i = self.instances.get_mut(&old.instance_id).unwrap();
        let mut tasks = HashSet::new();
        let mut timers = HashSet::new();
        for e in &i.history {
            match &e.event_type {
                Some(E::TaskScheduled(_)) => {
                    tasks.insert(e.event_id);
                }
                Some(E::TaskCompleted(c)) => {
                    tasks.remove(&c.task_scheduled_id);
                }
                Some(E::TaskFailed(c)) => {
                    tasks.remove(&c.task_scheduled_id);
                }
                Some(E::TimerCreated(_)) => {
                    timers.insert(e.event_id);
                }
                Some(E::TimerFired(t)) => {
                    timers.remove(&t.timer_id);
                }
                _ => {}
            }
        }
        i.pending = std::mem::take(&mut i.pending)
            .into_iter()
            .enumerate()
            .filter_map(|(n, d)| {
                let keep = match &d.event.event_type {
                    Some(E::TaskCompleted(c)) => tasks.remove(&c.task_scheduled_id),
                    Some(E::TaskFailed(c)) => tasks.remove(&c.task_scheduled_id),
                    Some(E::TimerFired(t)) => timers.remove(&t.timer_id),
                    Some(
                        E::SubOrchestrationInstanceCompleted(_)
                        | E::SubOrchestrationInstanceFailed(_),
                    ) => selected.contains(&n),
                    _ => true,
                };
                keep.then_some(d)
            })
            .collect();
        // Prefer existing leases, then queued work. Only recreate missing schedules.
        for a in self.in_flight.values_mut() {
            if a.orchestration_instance.as_ref() == Some(old) && tasks.remove(&a.task_id) {
                a.orchestration_instance = Some(i.identity.clone())
            }
        }
        self.queued.retain_mut(|a| {
            if a.orchestration_instance.as_ref() != Some(old) {
                return true;
            }
            if !tasks.remove(&a.task_id) {
                return false;
            }
            a.orchestration_instance = Some(i.identity.clone());
            true
        });
        for e in &i.history {
            match &e.event_type {
                Some(E::TaskScheduled(s)) if tasks.remove(&e.event_id) => {
                    self.queued.push(ActivityRequest {
                        task_id: e.event_id,
                        name: s.name.clone(),
                        input: s.input.clone(),
                        version: s.version.clone(),
                        tags: s.tags.clone(),
                        parent_trace_context: s.parent_trace_context.clone(),
                        timestamp: e.timestamp,
                        orchestration_instance: Some(i.identity.clone()),
                    })
                }
                Some(E::TimerCreated(t)) if timers.remove(&e.event_id) => {
                    i.timers.push((e.event_id, t.fire_at.unwrap()))
                }
                _ => {}
            }
        }
    }
}
struct Child {
    task: i32,
    created: SubOrchestrationInstanceCreatedEvent,
    buffered: Option<(usize, OrchestrationInstance)>,
    retry: bool,
}
