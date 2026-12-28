//! Nonblocking selection over buffered channels, raw events and terminal tasks.
//!
//! Adapted from durabletask-go task/channel.go and task/select.go (licenses/go.txt).
//! Feed events and task results in observed order. A pending selection registers
//! nothing. The caller decides when to try again. There is no coroutine scheduler,
//! unbuffered rendezvous, event routing or replay in this module.

use crate::composition::{CompositionError, Semantics, State, Task, TaskCollection};
use std::{collections::VecDeque, fmt, sync::Arc};

/// A buffered queue in one execution.
#[derive(Clone, Debug)]
pub struct Channel {
    owner: Arc<()>,
    index: usize,
}

/// A FIFO of raw event payloads. Decode only the selected payload.
#[derive(Clone, Debug)]
pub struct Event {
    owner: Arc<()>,
    index: usize,
}

/// An independent cancellation scope for one execution.
#[derive(Debug)]
pub struct Scope {
    owner: Arc<()>,
    canceled: bool,
}

impl Scope {
    /// Apply cancellation immediately to subsequent selections in this scope.
    pub fn cancel(&mut self) {
        self.canceled = true;
    }
}

/// Alternatives may be repeated. A winning send clones its value once.
#[derive(Debug)]
pub enum Case<'a, T> {
    /// Queue a value if space is available.
    Send(&'a Channel, T),
    /// Remove the oldest buffered value.
    Receive(&'a Channel),
    /// Remove the oldest event payload.
    Event(&'a Event),
    /// Observe a terminal task without consuming its result.
    Task(&'a Task),
}

/// The effect committed by a winning case.
#[derive(Debug, Eq, PartialEq)]
pub enum Selected<T> {
    /// One value was queued.
    Sent,
    /// One value was removed.
    Received(T),
    /// One raw payload was removed.
    Event(String),
    /// Inspect the winning task through [`Channels::tasks`].
    Task,
}

/// A rejected operation leaves all queues unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SelectError {
    /// No alternatives were supplied.
    Empty,
    /// A handle belongs to another execution.
    Foreign,
    /// The current or supplied scope was canceled.
    Canceled,
}

impl fmt::Display for SelectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "selection requires at least one case",
            Self::Foreign => "handle belongs to another execution",
            Self::Canceled => "selection canceled",
        })
    }
}

impl std::error::Error for SelectError {}

struct Buffer<T> {
    capacity: usize,
    values: VecDeque<(u64, T)>,
}

/// One execution with channel values `T`, task results `V` and task failures `E`.
/// Task outcomes carry the same sequence numbers as buffered values and events.
pub struct Channels<T, V, E> {
    owner: Arc<()>,
    next: u64,
    buffers: Vec<Buffer<T>>,
    events: Vec<VecDeque<(u64, String)>>,
    tasks: TaskCollection<(u64, V), (u64, E)>,
}

impl<T, V, E> Default for Channels<T, V, E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, V, E> Channels<T, V, E> {
    /// Start an empty execution.
    #[must_use]
    pub fn new() -> Self {
        Self {
            owner: Arc::new(()),
            next: 0,
            buffers: Vec::new(),
            events: Vec::new(),
            tasks: TaskCollection::new(Semantics::History),
        }
    }

    /// Create an active scope. All scopes in this execution share handles.
    #[must_use]
    pub fn scope(&self) -> Scope {
        Scope {
            owner: Arc::clone(&self.owner),
            canceled: false,
        }
    }

    /// Allocate a bounded FIFO. Zero capacity makes both operations pending.
    pub fn channel(&mut self, capacity: usize) -> Channel {
        let index = self.buffers.len();
        self.buffers.push(Buffer {
            capacity,
            values: VecDeque::new(),
        });
        Channel {
            owner: Arc::clone(&self.owner),
            index,
        }
    }

    /// Inspect queued values from oldest to newest.
    ///
    /// # Errors
    /// Returns [`SelectError::Foreign`] for another execution's queue.
    pub fn buffered(&self, channel: &Channel) -> Result<impl Iterator<Item = &T>, SelectError> {
        self.check(&channel.owner)?;
        Ok(self.buffers[channel.index]
            .values
            .iter()
            .map(|(_, value)| value))
    }

    /// Allocate an event queue.
    pub fn event(&mut self) -> Event {
        let index = self.events.len();
        self.events.push(VecDeque::new());
        Event {
            owner: Arc::clone(&self.owner),
            index,
        }
    }

    /// Record one payload at the current position.
    ///
    /// # Errors
    /// Returns [`SelectError::Foreign`] for another execution's event.
    pub fn raise(&mut self, event: &Event, payload: String) -> Result<(), SelectError> {
        self.check(&event.owner)?;
        self.events[event.index].push_back((self.next, payload));
        self.next += 1;
        Ok(())
    }

    /// Reserve one pending task.
    pub fn leaf(&mut self) -> Task {
        self.tasks.leaf()
    }

    /// Inspect recorded outcomes as (sequence, value) or (sequence, failure).
    pub fn tasks(&self) -> &TaskCollection<(u64, V), (u64, E)> {
        &self.tasks
    }

    /// Record a terminal outcome once. Duplicates return false.
    ///
    /// # Errors
    /// Returns [`CompositionError::ForeignTask`] for another execution's task.
    pub fn record(&mut self, task: &Task, result: Result<V, E>) -> Result<bool, CompositionError> {
        let stamped = result.map(|v| (self.next, v)).map_err(|e| (self.next, e));
        let changed = self.tasks.record(task, stamped)?;
        if changed {
            self.next += 1;
        }
        Ok(changed)
    }

    fn check(&self, owner: &Arc<()>) -> Result<(), SelectError> {
        if Arc::ptr_eq(owner, &self.owner) {
            Ok(())
        } else {
            Err(SelectError::Foreign)
        }
    }

    fn readiness(&self, case: &Case<'_, T>) -> Result<Option<u64>, SelectError> {
        Ok(match case {
            Case::Task(task) => match self.tasks.state(task).map_err(|_| SelectError::Foreign)? {
                State::Value((order, _)) | State::Failed((order, _)) => Some(*order),
                State::Pending => None,
                State::Winner(_) | State::All(_) => unreachable!("only leaves are exposed"),
            },
            Case::Event(event) => {
                self.check(&event.owner)?;
                self.events[event.index].front().map(|entry| entry.0)
            }
            Case::Receive(channel) => {
                self.check(&channel.owner)?;
                self.buffers[channel.index]
                    .values
                    .front()
                    .map(|entry| entry.0)
            }
            Case::Send(channel, _) => {
                self.check(&channel.owner)?;
                let buffer = &self.buffers[channel.index];
                (buffer.values.len() < buffer.capacity).then_some(self.next)
            }
        })
    }

    /// Commit the earliest ready case and return its zero-based index and effect.
    /// Sends become ready at selection time. Argument order breaks ties.
    /// Returns `Ok(None)` when all cases are pending.
    ///
    /// # Errors
    /// Returns [`SelectError::Empty`] for no cases, [`SelectError::Canceled`] if
    /// either scope is canceled, or [`SelectError::Foreign`] for foreign handles.
    pub fn select(
        &mut self,
        current: &Scope,
        supplied: &Scope,
        cases: &[Case<'_, T>],
    ) -> Result<Option<(usize, Selected<T>)>, SelectError>
    where
        T: Clone,
    {
        if cases.is_empty() {
            return Err(SelectError::Empty);
        }
        self.check(&current.owner)?;
        self.check(&supplied.owner)?;
        if current.canceled || supplied.canceled {
            return Err(SelectError::Canceled);
        }
        let mut winner = None;
        for (index, case) in cases.iter().enumerate() {
            if let Some(order) = self.readiness(case)?
                && winner.is_none_or(|(best, _)| order < best)
            {
                winner = Some((order, index));
            }
        }
        let Some((_, index)) = winner else {
            return Ok(None);
        };
        let effect = match &cases[index] {
            Case::Task(_) => Selected::Task,
            Case::Event(event) => {
                let (_, payload) = self.events[event.index].pop_front().expect("ready event");
                Selected::Event(payload)
            }
            Case::Receive(channel) => {
                let (_, value) = self.buffers[channel.index]
                    .values
                    .pop_front()
                    .expect("ready receive");
                Selected::Received(value)
            }
            Case::Send(channel, value) => {
                self.buffers[channel.index]
                    .values
                    .push_back((self.next, value.clone()));
                self.next += 1;
                Selected::Sent
            }
        };
        Ok(Some((index, effect)))
    }
}
