//! Independently awaited Go operations in a registered orchestration.
//! Adapted from durabletask-go/task/orchestrator.go and task/task.go.

use super::{
    Action, Event, RolloverProtocol,
    activity_context::ActivityCall,
    decode,
    task_registry::{ChildOptions, Orchestration},
};
use crate::{
    EntityId,
    entity_dispatch::OperationFailure,
    failure_properties::DurableError,
    wire::{
        EntityOperationCalledEvent, OrchestratorAction, SendEntityMessageAction,
        send_entity_message_action::EntityMessageType,
    },
};
use anyhow::{Context as _, Result, bail, ensure};
use serde_json::Value;
use std::{collections::HashMap, rc::Rc};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(super) enum Key {
    Activity(i32),
    Child(i32),
    Entity(String),
}
impl Key {
    // The start that a completed or failed result belongs to.
    fn of(event: &Event) -> Option<Self> {
        Some(match event {
            Event::TaskCompleted(e) => Self::Activity(e.task_scheduled_id),
            Event::TaskFailed(e) => Self::Activity(e.task_scheduled_id),
            Event::SubOrchestrationInstanceCompleted(e) => Self::Child(e.task_scheduled_id),
            Event::SubOrchestrationInstanceFailed(e) => Self::Child(e.task_scheduled_id),
            Event::EntityOperationCompleted(e) => Self::Entity(e.request_id.clone()),
            Event::EntityOperationFailed(e) => Self::Entity(e.request_id.clone()),
            _ => return None,
        })
    }
}

/// Starts without a blocked caller, by key with their action ID. As in Go, a
/// result settles its start wherever it arrives, also when nobody reads it.
#[derive(Default)]
pub(super) struct Unawaited(HashMap<Key, i32>);
impl Unawaited {
    pub(super) fn start(&mut self, key: Key, id: i32) {
        self.0.insert(key, id);
    }

    /// Accept one result of the right kind for each start that history has
    /// recorded. An unrecorded start is still among the queued actions.
    pub(super) fn claim(&mut self, event: &Event, queued: &[OrchestratorAction]) -> bool {
        let Some(key) = Key::of(event) else {
            return false;
        };
        let recorded = |id: &i32| !queued.iter().any(|action| action.id == *id);
        self.0.get(&key).is_some_and(recorded) && self.0.remove(&key).is_some()
    }
}

/// A single-use result belonging to one group in the current replay turn.
#[must_use]
pub struct PendingTask {
    owner: Rc<()>,
    key: Key,
}

struct Slot {
    name: String,
    result: Option<Result<Option<String>>>,
}

/// A group of operations whose replies can arrive in any order. Only the
/// requested handle is consumed. Replay discards the result of a handle that
/// outlives its group. Replaying the workflow recreates all handles.
pub struct ConcurrentTasks<'a, 'b, 'h> {
    workflow: &'a mut Orchestration<'b, 'h>,
    owner: Rc<()>,
    slots: HashMap<Key, Slot>,
}

impl<'b, 'h> Orchestration<'b, 'h> {
    /// Start a group of independently awaited activities, children and entity
    /// calls. Schedule the group before waiting. Propagate suspension with
    /// `?` and finish the group before starting unrelated work. Payloads use
    /// the raw JSON conventions of the underlying context.
    ///
    /// # Errors
    /// Requires active Go replay outside an entity critical section.
    pub fn concurrent_tasks(&mut self) -> Result<ConcurrentTasks<'_, 'b, 'h>> {
        let ctx = &self.context;
        ensure!(
            ctx.protocol == RolloverProtocol::Go && !ctx.waiting && !ctx.rollover_is_terminal(),
            "inactive Go turn"
        );
        ensure!(
            ctx.lock_phase().is_none(),
            "concurrent operations inside an entity critical section"
        );
        Ok(ConcurrentTasks {
            workflow: self,
            owner: Rc::new(()),
            slots: HashMap::new(),
        })
    }
}

impl ConcurrentTasks<'_, '_, '_> {
    fn register(&mut self, key: Key, name: &str) -> Result<PendingTask> {
        if self.slots.contains_key(&key) {
            return self
                .workflow
                .context
                .mismatch(format!("duplicate task {key:?}"));
        }
        self.slots.insert(
            key.clone(),
            Slot {
                name: name.into(),
                result: None,
            },
        );
        Ok(PendingTask {
            owner: self.owner.clone(),
            key,
        })
    }

    /// Schedule an activity with normal version, registration and tag checks.
    ///
    /// # Errors
    /// Rejects invalid calls and inconsistent replay.
    pub fn activity(&mut self, name: &str, call: &ActivityCall) -> Result<PendingTask> {
        self.before_schedule()?;
        let id = self.workflow.context.next_id;
        self.workflow.context.schedule_activity(name, call)?;
        self.register(Key::Activity(id), name)
    }

    /// Schedule a child using the registry's usual ID and version defaults.
    ///
    /// # Errors
    /// Rejects invalid options and inconsistent replay.
    pub fn child(&mut self, name: &str, options: &ChildOptions) -> Result<PendingTask> {
        self.before_schedule()?;
        let id = self.workflow.context.next_id;
        self.workflow.schedule_child(name, options)?;
        self.register(Key::Child(id), name)
    }

    /// Schedule a call with a deterministic request ID on a zero-reorder hub.
    ///
    /// # Errors
    /// Rejects unsupported entities, empty operations and inconsistent replay.
    pub fn entity(
        &mut self,
        target: &EntityId,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<PendingTask> {
        self.before_schedule()?;
        let ctx = &mut self.workflow.context;
        ensure!(
            ctx.entities_enabled,
            "entity calls require a zero reorder window"
        );
        ensure!(!operation.is_empty(), "entity operation is required");
        let request_id = ctx.request_id()?;
        let call = EntityOperationCalledEvent {
            request_id: request_id.clone(),
            operation: operation.into(),
            input: input.map(Value::to_string),
            parent_instance_id: Some(ctx.instance_id.into()),
            parent_execution_id: ctx.execution_id.clone(),
            target_instance_id: Some(target.to_string()),
            ..Default::default()
        };
        let id = ctx.next_id;
        ctx.schedule_unawaited(Action::SendEntityMessage(SendEntityMessageAction {
            entity_message_type: Some(EntityMessageType::EntityOperationCalled(call)),
        }))?;
        ctx.unawaited.start(Key::Entity(request_id.clone()), id);
        self.register(Key::Entity(request_id), operation)
    }

    // Rewind removes the failed activity's schedule. The retained result of
    // an earlier operation can now precede that schedule on every future replay.
    fn before_schedule(&mut self) -> Result<()> {
        ensure!(!self.workflow.context.waiting, "turn already suspended");
        if !self.slots.is_empty() {
            while self.receive(true)? {}
        }
        Ok(())
    }

    /// Await one handle. Other ready replies stay in this group.
    ///
    /// # Errors
    /// Propagate suspension and replay errors. Remote entity failures retain
    /// their operation details. Child and activity failures retain their task ID.
    pub fn wait(&mut self, task: PendingTask) -> Result<Value> {
        ensure!(Rc::ptr_eq(&self.owner, &task.owner), "foreign task handle");
        ensure!(!self.workflow.context.waiting, "turn already suspended");
        loop {
            if let Some(result) = self
                .slots
                .get_mut(&task.key)
                .context("unknown task")?
                .result
                .take()
            {
                self.slots.remove(&task.key);
                return decode(result?);
            }
            if !self.receive(false)? {
                self.workflow.context.waiting = true;
                bail!("waiting for durable task")
            }
        }
    }

    fn receive(&mut self, scheduling: bool) -> Result<bool> {
        let ctx = &mut self.workflow.context;
        // While the group is alive, its own results go to its slots.
        let mut unawaited = std::mem::take(&mut ctx.unawaited);
        let next = ctx.event();
        let mut claimed = false;
        if let Ok(Some((_, event))) = &next {
            let own = Key::of(event).is_some_and(|key| self.slots.contains_key(&key));
            claimed = unawaited.claim(event, &ctx.queued_actions);
            if claimed && !own {
                ctx.unawaited = unawaited;
                return Ok(true);
            }
        }
        ctx.unawaited = unawaited;
        let Some((id, event)) = next? else {
            return Ok(false);
        };
        let (key, result) = match event {
            Event::TaskCompleted(e) => (Key::Activity(e.task_scheduled_id), Ok(e.result)),
            Event::TaskFailed(e) => (Key::Activity(e.task_scheduled_id), Err(e.failure_details)),
            Event::SubOrchestrationInstanceCompleted(e) => {
                (Key::Child(e.task_scheduled_id), Ok(e.result))
            }
            Event::SubOrchestrationInstanceFailed(e) => {
                (Key::Child(e.task_scheduled_id), Err(e.failure_details))
            }
            Event::EntityOperationCompleted(e) => (Key::Entity(e.request_id), Ok(e.output)),
            Event::EntityOperationFailed(e) => (Key::Entity(e.request_id), Err(e.failure_details)),
            schedule @ (Event::TaskScheduled(_)
            | Event::SubOrchestrationInstanceCreated(_)
            | Event::EntityOperationCalled(_))
                if scheduling =>
            {
                // Leave the actual schedule for the normal deterministic matcher.
                // The clock is set by the preceding OrchestratorStarted marker.
                ctx.put_back(id, schedule);
                return Ok(false);
            }
            other => {
                let message = format!("unexpected event {id} while awaiting concurrent operations");
                return ctx.changed(id, &other, message);
            }
        };
        let Some(slot) = self.slots.get_mut(&key) else {
            return ctx.mismatch(format!("unexpected reply for {key:?}"));
        };
        if slot.result.is_some() {
            return ctx.mismatch(format!("duplicate reply for {key:?}"));
        }
        // Otherwise the slot takes a result that history did not start yet, and
        // the real one is later discarded as unawaited.
        if !claimed {
            return ctx.mismatch(format!("reply for {key:?} before its start"));
        }
        slot.result = Some(match result {
            Ok(raw) => Ok(raw),
            Err(None) => return ctx.mismatch(format!("missing failure details for {key:?}")),
            Err(Some(details)) => Err(match key {
                Key::Entity(_) => OperationFailure(details).into(),
                Key::Activity(id) | Key::Child(id) => DurableError::TaskFailed {
                    name: slot.name.clone(),
                    id,
                    details: Box::new(details),
                }
                .into(),
            }),
        });
        Ok(true)
    }
}
