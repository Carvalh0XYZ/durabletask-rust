//! Cooperative channel waits for one inline replay turn.
//!
//! Adapted from durabletask-go/task/{channel,select}.go (licenses/go.txt).
//! Register each branch's next selection, then resume branches whose waits
//! have outcomes. Drive durable work through the workflow context. Drop this
//! collection on suspension and reconstruct it during replay. This layer
//! does not schedule callbacks or interpret durable history.

use crate::{
    channels::{Case, Channel, Channels, Scope, SelectError, Selected},
    composition::Task,
    task_cancel::{EventChannel, Scope as EventScope, Scopes},
};
use anyhow::{Result, ensure};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    any::type_name,
    cell::{Cell, OnceCell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

/// Read a buffered event and retain the requested Rust type in decode errors.
///
/// # Errors
/// Preserves cancellation, owner validation and the original JSON error.
pub fn try_typed<T: DeserializeOwned>(
    scopes: &mut Scopes<'_, '_>,
    scope: &EventScope,
    channel: &EventChannel<T>,
) -> Result<Option<T>> {
    scopes.try_receive(scope, channel).map_err(|error| {
        if error.is::<serde_json::Error>() {
            error.context(format!("cannot decode event as {}:", type_name::<T>()))
        } else {
            error
        }
    })
}

/// A shared channel identity within a turn.
#[derive(Clone)]
pub struct Port {
    queue: Rc<Channel>,
    rendezvous: bool,
}

/// An independent cancellation boundary for a set of registrations.
#[derive(Clone)]
pub struct Branch(Rc<RefCell<Scope>>, Rc<()>);

/// One alternative. The index in the submitted slice identifies the winner.
#[derive(Clone)]
pub enum Choice<T> {
    /// Offer a value.
    Send(Port, T),
    /// Accept a value.
    Receive(Port),
    /// Observe a completed leaf.
    Task(Task),
}

type Outcome<T> = Result<(usize, Selected<T>), SelectError>;

/// A single assignment result shared with the waiting branch.
#[derive(Clone)]
pub struct Wait<T>(Rc<OnceCell<Outcome<T>>>, Rc<Cell<usize>>);
impl<T> Wait<T> {
    /// Borrow the committed result without consuming it.
    #[must_use]
    pub fn outcome(&self) -> Option<&Outcome<T>> {
        self.0.get()
    }
    /// Number of readiness checks made for this group.
    #[must_use]
    pub fn polls(&self) -> usize {
        self.1.get()
    }
    fn publish(&self, result: Outcome<T>) {
        let _ = self.0.set(result);
    }
}

struct Group<T> {
    branch: Branch,
    cases: Vec<Choice<T>>,
    wait: Wait<T>,
}
impl<T> Drop for Group<T> {
    fn drop(&mut self) {
        if self.wait.outcome().is_none() {
            self.wait.publish(Err(SelectError::Canceled));
        }
    }
}

/// Pending groups are kept in registration order. One group can commit once.
pub struct Selections<T> {
    owner: Rc<()>,
    engine: Channels<T, Value, anyhow::Error>,
    pending: VecDeque<Group<T>>,
}
impl<T> Default for Selections<T> {
    fn default() -> Self {
        Self {
            owner: Rc::new(()),
            engine: Channels::new(),
            pending: VecDeque::new(),
        }
    }
}

impl<T: Clone> Selections<T> {
    /// Create a branch whose waits can be canceled together.
    #[must_use]
    pub fn scope(&self) -> Branch {
        Branch(
            Rc::new(RefCell::new(self.engine.scope())),
            Rc::clone(&self.owner),
        )
    }
    /// Allocate a FIFO or a synchronous port for capacity zero.
    pub fn channel(&mut self, capacity: usize) -> Port {
        Port {
            queue: Rc::new(self.engine.channel(capacity)),
            rendezvous: capacity == 0,
        }
    }
    /// Count queued values.
    ///
    /// # Errors
    /// Rejects foreign ports.
    pub fn buffered(&self, port: &Port) -> Result<usize, SelectError> {
        Ok(self.engine.buffered(&port.queue)?.count())
    }
    /// Count outstanding selections, including those with multiple cases.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.pending.len()
    }
    /// Count the waiting sends and receives for this port across all groups.
    #[must_use]
    pub fn pending_operations(&self, port: &Port) -> (usize, usize) {
        let mut counts = (0, 0);
        for case in self.pending.iter().flat_map(|group| &group.cases) {
            match case {
                Choice::Send(p, _) if Rc::ptr_eq(&p.queue, &port.queue) => counts.0 += 1,
                Choice::Receive(p) if Rc::ptr_eq(&p.queue, &port.queue) => counts.1 += 1,
                _ => {}
            }
        }
        counts
    }
    /// Check for a local deadlock once all runnable branches and durable
    /// sources have been exhausted. Never call this while awaiting history.
    ///
    /// # Errors
    /// Returns a deadlock error if any branch still needs a peer.
    pub fn finish_local(&self) -> Result<()> {
        ensure!(
            self.pending.is_empty(),
            "orchestration deadlock: channel operations are waiting with no pending durable work or external event receiver"
        );
        Ok(())
    }
    /// Reserve an external task result.
    pub fn leaf(&mut self) -> Task {
        self.engine.leaf()
    }
    /// Publish a task result and settle its waiting groups before returning.
    ///
    /// # Errors
    /// Rejects foreign tasks and propagates selection errors.
    pub fn record(&mut self, task: &Task, result: Result<Value>) -> Result<bool> {
        let changed = self.engine.record(task, result)?;
        if changed {
            self.drain_ready()?;
        }
        Ok(changed)
    }
    /// Read an observed terminal result. A pending task has no result.
    ///
    /// # Errors
    /// Rejects foreign tasks and unexpected group handles.
    pub fn result(&self, task: &Task) -> Result<Option<Result<&Value, &anyhow::Error>>> {
        use crate::composition::State;
        match self.engine.tasks().state(task)? {
            State::Value((_, v)) => Ok(Some(Ok(v))),
            State::Failed((_, e)) => Ok(Some(Err(e))),
            State::Pending => Ok(None),
            _ => anyhow::bail!("expected leaf task"),
        }
    }
    /// Withdraw all pending waits on this branch, leaving committed pairs intact.
    ///
    /// # Errors
    /// Rejects a foreign branch.
    pub fn cancel(&mut self, branch: &Branch) -> Result<(), SelectError> {
        if !Rc::ptr_eq(&self.owner, &branch.1) {
            return Err(SelectError::Foreign);
        }
        branch.0.borrow_mut().cancel();
        self.pending
            .retain(|group| !Rc::ptr_eq(&group.branch.0, &branch.0));
        Ok(())
    }
    /// Snapshot the cases. Already recorded outcomes take priority over a
    /// fresh handoff. For synchronous pairs, scan incoming cases in order,
    /// then waiting groups in FIFO order and their cases in declaration order.
    ///
    /// # Errors
    /// Rejects empty, canceled and foreign selections before registration.
    pub fn select(&mut self, branch: &Branch, cases: &[Choice<T>]) -> Result<Wait<T>, SelectError> {
        let group = Group {
            branch: branch.clone(),
            cases: cases.to_vec(),
            wait: Wait(Rc::new(OnceCell::new()), Rc::new(Cell::new(0))),
        };
        let wait = group.wait.clone();
        if let Some(outcome) = Self::attempt(&mut self.engine, &group)? {
            wait.publish(Ok(outcome));
            self.drain_ready()?;
        } else if let Some((at, incoming, peer)) = self.pair(cases) {
            let other = self.pending.remove(at).expect("registered peer");
            other.wait.publish(Ok(peer));
            wait.publish(Ok(incoming));
        } else {
            self.pending.push_back(group);
        }
        Ok(wait)
    }
    fn attempt(
        engine: &mut Channels<T, Value, anyhow::Error>,
        group: &Group<T>,
    ) -> Result<Option<(usize, Selected<T>)>, SelectError> {
        group.wait.1.set(group.wait.polls().saturating_add(1));
        let cases: Vec<_> = group
            .cases
            .iter()
            .map(|case| match case {
                Choice::Send(port, v) => Case::Send(&port.queue, v.clone()),
                Choice::Receive(port) => Case::Receive(&port.queue),
                Choice::Task(task) => Case::Task(task),
            })
            .collect();
        let scope = group.branch.0.borrow();
        engine.select(&scope, &scope, &cases)
    }
    fn drain_ready(&mut self) -> Result<(), SelectError> {
        let mut index = 0;
        while index < self.pending.len() {
            if let Some(outcome) = Self::attempt(&mut self.engine, &self.pending[index])? {
                let group = self.pending.remove(index).expect("pending index");
                group.wait.publish(Ok(outcome));
                // A newly freed slot may unblock an older sender.
                index = 0;
            } else {
                index += 1;
            }
        }
        Ok(())
    }
    fn pair(&self, cases: &[Choice<T>]) -> Option<Pair<T>> {
        for (i, case) in cases.iter().enumerate() {
            for (at, group) in self.pending.iter().enumerate() {
                for (j, other) in group.cases.iter().enumerate() {
                    match (case, other) {
                        (Choice::Send(a, v), Choice::Receive(b))
                            if a.rendezvous && Rc::ptr_eq(&a.queue, &b.queue) =>
                        {
                            return Some((
                                at,
                                (i, Selected::Sent),
                                (j, Selected::Received(v.clone())),
                            ));
                        }
                        (Choice::Receive(a), Choice::Send(b, v))
                            if a.rendezvous && Rc::ptr_eq(&a.queue, &b.queue) =>
                        {
                            return Some((
                                at,
                                (i, Selected::Received(v.clone())),
                                (j, Selected::Sent),
                            ));
                        }
                        _ => {}
                    }
                }
            }
        }
        None
    }
}
type Pair<T> = (usize, (usize, Selected<T>), (usize, Selected<T>));
