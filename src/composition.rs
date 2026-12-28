//! Deterministic composition of terminal task results within one replay.
//!
//! Adapted from Microsoft durabletask-go task/select.go and task/task.go,
//! and durabletask-python durabletask/task.py. See licenses/go.txt and
//! licenses/python.txt. This collection does not schedule or poll work.
//!
//! # Examples
//!
//! ```
//! use durabletask::composition::{Semantics, State, TaskCollection};
//!
//! # fn example() -> Result<(), durabletask::composition::CompositionError> {
//! let mut tasks = TaskCollection::<u32, String>::new(Semantics::History);
//! let fan = [tasks.leaf(), tasks.leaf()];
//! let race = tasks.when_any(&fan)?;
//! let join = tasks.when_all(&fan)?;
//! tasks.record(&fan[1], Ok(5))?;
//! assert_eq!(tasks.state(&race)?, State::Winner(&fan[1]));
//! assert_eq!(tasks.state(&join)?, State::Pending);
//! tasks.record(&fan[0], Ok(3))?;
//! assert_eq!(tasks.state(&join)?, State::All(&fan));
//! # Ok(())
//! # }
//! # example()?;
//! # Ok::<(), durabletask::composition::CompositionError>(())
//! ```

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::Arc,
};

/// How to observe tasks that were already complete when a group was created.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Semantics {
    /// Go's history order, including for already completed children.
    /// Empty joins succeed and empty races return an error.
    History,
    /// Python observes precompleted children in input order and propagates
    /// live notifications depth first. Both empty groups remain pending.
    Python,
}

/// A handle scoped to one collection. Cloning preserves task identity.
#[derive(Clone, Debug)]
#[must_use]
pub struct Task {
    owner: Arc<()>,
    index: usize,
}

impl PartialEq for Task {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index && Arc::ptr_eq(&self.owner, &other.owner)
    }
}

impl Eq for Task {}

/// A borrowed view of the result at the current history position.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum State<'a, T, E> {
    /// No terminal result is visible yet.
    Pending,
    /// The result of a successful leaf.
    Value(&'a T),
    /// The original failure of a leaf or the first failed child of a finished join.
    Failed(&'a E),
    /// Successful direct children in input order, including duplicate references.
    All(&'a [Task]),
    /// The first completed direct child, which may itself have failed.
    Winner(&'a Task),
}

/// Counts of direct child positions in a join.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Progress {
    /// Positions whose child succeeded or failed.
    pub completed: usize,
    /// Positions still waiting for their child.
    pub pending: usize,
}

/// Invalid task operations. Task failures are reported through [`State`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CompositionError {
    /// The handle belongs to a different collection.
    ForeignTask,
    /// A race in history mode needs at least one child.
    EmptyRace,
    /// Only leaves accept external results.
    NotLeaf,
    /// Only joins report child counts.
    NotJoin,
    /// The Python direct completion API rejects a second terminal result.
    AlreadyCompleted,
}

impl fmt::Display for CompositionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ForeignTask => "task belongs to another collection",
            Self::EmptyRace => "a race requires at least one task",
            Self::NotLeaf => "only a leaf can receive a result",
            Self::NotJoin => "progress requires a join",
            Self::AlreadyCompleted => "task already completed",
        })
    }
}

impl std::error::Error for CompositionError {}

enum Kind<T, E> {
    Leaf(Option<Result<T, Arc<E>>>),
    All {
        children: Vec<Task>,
        pending: usize,
        failure: Option<Arc<E>>,
    },
    Any {
        children: Vec<Task>,
        winner: Option<Task>,
    },
}

struct Node<T, E> {
    kind: Kind<T, E>,
    order: Option<usize>,
    // Parent indices increase in subscription order. Each edge holds its
    // multiplicity so one delivery satisfies every duplicate position.
    parents: BTreeMap<usize, usize>,
}

impl<T, E> Node<T, E> {
    fn failure(&self) -> Option<&Arc<E>> {
        match &self.kind {
            Kind::Leaf(Some(Err(error))) => Some(error),
            Kind::All { failure, .. } => failure.as_ref(),
            Kind::Leaf(_) | Kind::Any { .. } => None,
        }
    }
}

/// Tasks for one execution, rebuilt in deterministic scheduling order.
///
/// Feed only terminal results in the order the orchestration observes them.
/// A retryable attempt stays pending until the logical task settles. Handles
/// never cross collections. Group construction can only reference existing
/// nodes, so cycles cannot be created.
pub struct TaskCollection<T, E> {
    semantics: Semantics,
    owner: Arc<()>,
    nodes: Vec<Node<T, E>>,
    completed: usize,
}

impl<T, E> TaskCollection<T, E> {
    /// Start an empty collection with explicit ordering and empty-group rules.
    #[must_use]
    pub fn new(semantics: Semantics) -> Self {
        Self {
            semantics,
            owner: Arc::new(()),
            nodes: Vec::new(),
            completed: 0,
        }
    }

    /// Reserve one logical task. Keep its handle with the scheduled action.
    pub fn leaf(&mut self) -> Task {
        self.insert(Kind::Leaf(None), false)
    }

    /// Join all positions. A failure becomes visible only after the last child.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] for any foreign child.
    pub fn when_all(&mut self, children: &[Task]) -> Result<Task, CompositionError> {
        self.validate(children)?;
        let pending = children
            .iter()
            .filter(|c| self.nodes[c.index].order.is_none())
            .count();
        let failure = self
            .first_ready(children, true)
            .and_then(|c| self.nodes[c.index].failure())
            .cloned();
        let ready = pending == 0 && (!children.is_empty() || self.semantics == Semantics::History);
        let group = self.insert(
            Kind::All {
                children: children.to_vec(),
                pending,
                failure,
            },
            ready,
        );
        if !ready {
            self.subscribe(&group, children);
        }
        Ok(group)
    }

    /// Race direct children without cancelling or consuming the losers.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] for any foreign child or
    /// [`CompositionError::EmptyRace`] for an empty race in history mode.
    pub fn when_any(&mut self, children: &[Task]) -> Result<Task, CompositionError> {
        self.validate(children)?;
        if children.is_empty() && self.semantics == Semantics::History {
            return Err(CompositionError::EmptyRace);
        }
        if let Some(winner) = self.first_ready(children, false) {
            return Ok(self.insert(
                Kind::Any {
                    children: Vec::new(),
                    winner: Some(winner.clone()),
                },
                true,
            ));
        }
        let group = self.insert(
            Kind::Any {
                children: children.to_vec(),
                winner: None,
            },
            false,
        );
        self.subscribe(&group, children);
        Ok(group)
    }

    /// Record one terminal history result. A repeat returns false without mutation.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] or [`CompositionError::NotLeaf`]
    /// for an invalid destination.
    pub fn record(&mut self, task: &Task, result: Result<T, E>) -> Result<bool, CompositionError> {
        self.record_with(task, result, |_, _| true)
    }

    // Python callback failures may leave an already completed join unpublished.
    // The caller still receives the remaining sibling notifications.
    pub(crate) fn record_with(
        &mut self,
        task: &Task,
        result: Result<T, E>,
        mut publish: impl FnMut(&Task, Option<&E>) -> bool,
    ) -> Result<bool, CompositionError> {
        self.check(task)?;
        let Kind::Leaf(slot) = &mut self.nodes[task.index].kind else {
            return Err(CompositionError::NotLeaf);
        };
        if slot.is_some() {
            return Ok(false);
        }
        *slot = Some(result.map_err(Arc::new));
        let mut queue = VecDeque::with_capacity(self.nodes[task.index].parents.len());
        self.publish(task.index, &mut queue);
        self.propagate(queue, &mut publish);
        Ok(true)
    }

    /// Complete a leaf directly using the selected SDK's duplicate policy.
    ///
    /// # Errors
    ///
    /// Propagates [`Self::record`] errors. Python also returns
    /// [`CompositionError::AlreadyCompleted`] for repeated direct completion.
    pub fn complete(
        &mut self,
        task: &Task,
        result: Result<T, E>,
    ) -> Result<bool, CompositionError> {
        let changed = self.record(task, result)?;
        if !changed && self.semantics == Semantics::Python {
            return Err(CompositionError::AlreadyCompleted);
        }
        Ok(changed)
    }

    /// Inspect a result without advancing history or taking ownership.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] for a foreign handle.
    pub fn state(&self, task: &Task) -> Result<State<'_, T, E>, CompositionError> {
        self.check(task)?;
        let node = &self.nodes[task.index];
        if node.order.is_none() {
            return Ok(State::Pending);
        }
        Ok(match &node.kind {
            Kind::Leaf(Some(Ok(value))) => State::Value(value),
            Kind::Leaf(Some(Err(error)))
            | Kind::All {
                failure: Some(error),
                ..
            } => State::Failed(error.as_ref()),
            Kind::All {
                children,
                failure: None,
                ..
            } => State::All(children),
            Kind::Any {
                winner: Some(winner),
                ..
            } => State::Winner(winner),
            Kind::Leaf(None) | Kind::Any { winner: None, .. } => State::Pending,
        })
    }

    /// Read join counts, counting duplicate child positions individually.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] or [`CompositionError::NotJoin`].
    pub fn progress(&self, task: &Task) -> Result<Progress, CompositionError> {
        self.check(task)?;
        let Kind::All {
            children, pending, ..
        } = &self.nodes[task.index].kind
        else {
            return Err(CompositionError::NotJoin);
        };
        Ok(Progress {
            completed: children.len() - *pending,
            pending: *pending,
        })
    }

    /// Count distinct groups still waiting for this task.
    ///
    /// # Errors
    ///
    /// Returns [`CompositionError::ForeignTask`] for a foreign handle.
    pub fn dependents(&self, task: &Task) -> Result<usize, CompositionError> {
        self.check(task)?;
        Ok(self.nodes[task.index].parents.len())
    }

    fn check(&self, task: &Task) -> Result<(), CompositionError> {
        if Arc::ptr_eq(&self.owner, &task.owner) {
            Ok(())
        } else {
            Err(CompositionError::ForeignTask)
        }
    }

    fn validate(&self, children: &[Task]) -> Result<(), CompositionError> {
        children.iter().try_for_each(|child| self.check(child))
    }

    fn first_ready<'a>(&self, children: &'a [Task], failures_only: bool) -> Option<&'a Task> {
        let mut ready = children.iter().filter_map(|child| {
            let node = &self.nodes[child.index];
            let order = node.order?;
            (!failures_only || node.failure().is_some()).then_some((order, child))
        });
        match self.semantics {
            Semantics::History => ready.min_by_key(|(order, _)| *order),
            Semantics::Python => ready.next(),
        }
        .map(|(_, child)| child)
    }

    fn insert(&mut self, kind: Kind<T, E>, ready: bool) -> Task {
        let index = self.nodes.len();
        self.nodes.push(Node {
            kind,
            order: None,
            parents: BTreeMap::new(),
        });
        if ready {
            self.stamp(index);
        }
        Task {
            owner: Arc::clone(&self.owner),
            index,
        }
    }

    fn subscribe(&mut self, group: &Task, children: &[Task]) {
        for child in children {
            let node = &mut self.nodes[child.index];
            if node.order.is_none() {
                // Bounded by the length of the group's child slice.
                *node.parents.entry(group.index).or_default() += 1;
            }
        }
    }

    fn stamp(&mut self, index: usize) {
        // Each node receives one stamp, so the count cannot exceed nodes.len().
        self.nodes[index].order = Some(self.completed);
        self.completed += 1;
    }

    pub(crate) fn notify(&mut self, parent: &Task, child: &Task) -> Result<bool, CompositionError> {
        self.check(parent)?;
        self.check(child)?;
        if self.nodes[child.index].order.is_none() {
            return Ok(false);
        }
        Ok(self.propagate(
            VecDeque::from([(child.index, parent.index)]),
            &mut |_, _| true,
        ))
    }

    fn propagate(
        &mut self,
        mut queue: VecDeque<(usize, usize)>,
        publish: &mut impl FnMut(&Task, Option<&E>) -> bool,
    ) -> bool {
        let mut delivered = false;
        while let Some((child, parent)) = queue.pop_front() {
            // Consume each edge exactly once, even on duplicate delivery or a lost race.
            let Some(count) = self.nodes[child].parents.remove(&parent) else {
                continue;
            };
            if self.nodes[parent].order.is_some() {
                continue;
            }
            delivered = true;
            let failure = self.nodes[child].failure().cloned();
            let losers = match &mut self.nodes[parent].kind {
                Kind::All {
                    pending,
                    failure: first,
                    ..
                } => {
                    // One notice per distinct child, with its exact multiplicity.
                    *pending -= count;
                    if first.is_none() {
                        *first = failure;
                    }
                    if *pending != 0 {
                        continue;
                    }
                    Vec::new()
                }
                Kind::Any { children, winner } => {
                    *winner = Some(Task {
                        owner: Arc::clone(&self.owner),
                        index: child,
                    });
                    std::mem::take(children)
                }
                Kind::Leaf(_) => unreachable!("only groups subscribe to children"),
            };
            for other in losers {
                self.nodes[other.index].parents.remove(&parent);
            }
            let handle = Task {
                owner: Arc::clone(&self.owner),
                index: parent,
            };
            if publish(&handle, self.nodes[parent].failure().map(Arc::as_ref)) {
                self.publish(parent, &mut queue);
            } else {
                self.stamp(parent);
                self.nodes[parent].parents.clear();
            }
        }
        delivered
    }

    fn publish(&mut self, index: usize, queue: &mut VecDeque<(usize, usize)>) {
        self.stamp(index);
        let parents = self.nodes[index].parents.keys().copied();
        match self.semantics {
            Semantics::History => {
                queue.extend(parents.map(|parent| (index, parent)));
            }
            Semantics::Python => {
                // Emulate synchronous callbacks in subscription order, without recursion.
                for parent in parents.rev() {
                    queue.push_front((index, parent));
                }
            }
        }
    }
}
