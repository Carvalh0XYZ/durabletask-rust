//! Graceful shutdown for one sequential worker stream.
//!
//! Intake and settlement have different cancellation boundaries. As in
//! Microsoft durabletask-go's client/grpc_worker.go, keep the lease-owning
//! stream open while settling a received delivery. A stop before startup
//! is sticky, as in durabletask-python's async worker manager.

use anyhow::Result;
use tokio::sync::watch;

/// How a single worker run ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WorkerExit {
    /// Intake ended intentionally and all callback settlements succeeded. For a
    /// `Session` this covers the settlements of the shutdown. An earlier one that
    /// the scheduler did not confirm went to the `SessionObserver`.
    Drained,
    /// A callback returned an error. The owner receives the original error.
    Failed,
    /// The owner dropped the run without a result. Settlement may be unknown.
    Cancelled,
}

/// Single-use owner of the listener and its completion signal.
#[derive(Debug)]
#[must_use = "run the worker or its observers will see cancellation"]
pub struct WorkerRun {
    // Keep a sender so dropping all control handles cannot end intake.
    stop: watch::Sender<bool>,
    // Only this owner can publish a result. Closure without a value is cancellation.
    done: watch::Sender<Option<WorkerExit>>,
}

/// A cloneable stop request and terminal result observer for one run.
#[derive(Clone, Debug)]
pub struct WorkerHandle {
    stop: watch::Sender<bool>,
    done: watch::Receiver<Option<WorkerExit>>,
}

/// Create independent control state for a new worker run.
///
/// # Examples
///
/// ```
/// use durabletask::worker_drain::{WorkerExit, worker_run};
///
/// # async fn example() -> anyhow::Result<()> {
/// let (run, handle) = worker_run();
/// let mut items = Vec::new();
/// run.run(
///     &mut items,
///     async |_| Ok(()),
///     async |_| Ok(7_u8),
///     async |items, item| {
///         items.push(item);
///         Ok(false)
///     },
///     async |_, _| Ok(()),
/// ).await?;
/// assert_eq!(items, [7]);
/// assert_eq!(handle.wait().await, WorkerExit::Drained);
/// # Ok(())
/// # }
/// ```
pub fn worker_run() -> (WorkerRun, WorkerHandle) {
    let (stop, _) = watch::channel(false);
    let (done, result) = watch::channel(None);
    let run = WorkerRun {
        stop: stop.clone(),
        done,
    };
    (run, WorkerHandle { stop, done: result })
}

impl WorkerHandle {
    /// Stop intake once, without cancelling any settlement in progress.
    pub fn stop(&self) {
        self.stop.send_if_modified(|requested| {
            let changed = !*requested;
            *requested = true;
            changed
        });
    }

    /// Observe the terminal result, including after shutdown.
    ///
    /// Dropping this future affects neither the worker nor other waiters.
    pub async fn wait(&self) -> WorkerExit {
        let mut done = self.done.clone();
        done.wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|value| *value)
            .unwrap_or(WorkerExit::Cancelled)
    }

    /// Request stop and wait for the listener to release its stream.
    ///
    /// Keep polling the owner concurrently. To bound the caller's wait,
    /// time out this future and retain the owner. A timed-out waiter cannot
    /// establish whether an outstanding acknowledgement succeeded.
    pub async fn shutdown(&self) -> WorkerExit {
        self.stop();
        self.wait().await
    }
}

impl WorkerRun {
    /// Drive one stream, serially settling each received item.
    ///
    /// `open` includes the handshake. `receive` returns a delivery or a stream
    /// error. Both must tolerate cancellation and must not spawn detached
    /// intake tasks. A read that returns a delivery transfers its lease here.
    ///
    /// `execute` owns admitted work through completion or explicit abandonment.
    /// It returns true to continue or false after the final settlement. If stop
    /// wins at handoff, only `abandon` runs. Neither callback races against stop.
    /// Do not drop this future to request a drain. Use [`WorkerHandle::stop`].
    ///
    /// # Errors
    ///
    /// Propagates the first open, receive, execution or abandonment error.
    /// A failed acknowledgement can have an unknown outcome. The driver
    /// never issues a second settlement for that delivery.
    pub async fn run<C, S, I>(
        self,
        client: &mut C,
        open: impl AsyncFnOnce(&mut C) -> Result<S>,
        mut receive: impl AsyncFnMut(&mut S) -> Result<I>,
        mut execute: impl AsyncFnMut(&mut C, I) -> Result<bool>,
        abandon: impl AsyncFnOnce(&mut C, I) -> Result<()>,
    ) -> Result<()> {
        let mut intake = self.intake();
        // This scope releases the stream before any waiter observes success
        // or failure. Dropping the owner instead closes the result channel.
        let result = async {
            let Some(mut stream) = intake.accept(open(client)).await? else {
                return Ok(());
            };
            while let Some(item) = intake.accept(receive(&mut stream)).await? {
                // Admission linearizes at this read. A stop may have arrived
                // inside the successful receive poll. Keep the stream live
                // through either path, without holding a watch borrow.
                if intake.stopped() {
                    return abandon(client, item).await;
                }
                if !execute(client, item).await? {
                    return Ok(());
                }
            }
            Ok(())
        }
        .await;
        self.finish(result)
    }

    pub(crate) fn intake(&self) -> Intake {
        Intake(self.stop.subscribe())
    }

    pub(crate) fn finish(self, result: Result<()>) -> Result<()> {
        let exit = if result.is_ok() {
            WorkerExit::Drained
        } else {
            WorkerExit::Failed
        };
        self.done.send_modify(|slot| *slot = Some(exit));
        result
    }
}

/// Only opening and receiving are cancellable. Once admitted, settle the
/// lease with the stream still open, even if a stop arrives during execution.
pub(crate) struct Intake(watch::Receiver<bool>);

impl Intake {
    pub(crate) async fn accept<T>(
        &mut self,
        next: impl Future<Output = Result<T>>,
    ) -> Result<Option<T>> {
        tokio::select! {
            biased;
            _ = self.0.wait_for(|requested| *requested) => Ok(None),
            delivery = next => delivery.map(Some),
        }
    }

    pub(crate) fn stopped(&self) -> bool {
        *self.0.borrow()
    }
}
