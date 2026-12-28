//! Background dispatch and bounded shutdown for the in-memory host.
//! Adapted from durabletask-go/durabletasktest/host.go (licenses/go.txt).

use crate::{
    activity_context::ActivityLifetime,
    local_host::LocalHost,
    task_registry::TaskRegistry,
    wire::{CreateInstanceRequest, OrchestrationState, OrchestrationStatus},
};
use std::{sync::mpsc, thread};
use tokio::{
    sync::{oneshot, watch},
    time::{Instant, timeout_at},
};
use tonic::Status;

type Command = Box<dyn FnOnce(&mut LocalHost) + Send>;
type Result<T> = std::result::Result<T, Status>;

/// A single local dispatcher. Synchronous handlers run on a dedicated thread.
/// Commands are serialized between deliveries. Shutdown uses a separate
/// cancellation source so a blocked activity cannot block its own stop signal.
///
/// Logical time remains under caller control through [Self::access]. Dropping
/// this handle requests immediate cooperative cancellation without waiting.
pub struct RunningHost {
    commands: Option<mpsc::Sender<Command>>,
    cancel: watch::Sender<bool>,
    finished: watch::Receiver<Option<Result<()>>>,
    worker: Option<thread::JoinHandle<()>>,
}

fn check_startup(startup: Option<&ActivityLifetime>) -> Result<()> {
    if let Some(context) = startup {
        if *context.cancellation.borrow() {
            return Err(Status::cancelled("local host startup cancelled"));
        }
        if context
            .deadline
            .is_some_and(|at| Instant::from_std(at) <= Instant::now())
        {
            return Err(Status::deadline_exceeded("local host startup expired"));
        }
    }
    Ok(())
}

async fn ready(startup: Option<&ActivityLifetime>, ready: oneshot::Receiver<()>) -> Result<()> {
    let cancelled = async {
        if let Some(context) = startup {
            let mut source = context.cancellation.clone();
            if source.wait_for(|cancel| *cancel).await.is_ok() {
                return;
            }
        }
        std::future::pending::<()>().await
    };
    let handshake = async {
        tokio::select! {
            biased;
            () = cancelled => Err(Status::cancelled("local host startup cancelled")),
            result = ready => result.map_err(|_| Status::internal("local worker exited during startup")),
        }
    };
    if let Some(deadline) = startup.and_then(|ctx| ctx.deadline) {
        timeout_at(deadline.into(), handshake)
            .await
            .map_err(|_| Status::deadline_exceeded("local host startup expired"))?
    } else {
        handshake.await
    }
}

fn dispatch(
    mut host: LocalHost,
    registry: TaskRegistry,
    lifetime: ActivityLifetime,
    commands: mpsc::Receiver<Command>,
) -> Result<()> {
    let executor = registry.executor().with_activity_lifetime(&lifetime);
    loop {
        match commands.try_recv() {
            Ok(command) => command(&mut host),
            Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        let count = host.drive(&executor, 1).map_err(|error| {
            error
                .downcast::<Status>()
                .unwrap_or_else(|e| Status::internal(e.to_string()))
        })?;
        if count == 0 {
            let Ok(command) = commands.recv() else {
                return Ok(());
            };
            command(&mut host);
        }
    }
}

impl RunningHost {
    /// Start dispatch with the supplied registry and preconfigured local host.
    /// The caller's deadline and cancellation apply through readiness only.
    /// Activities receive a new host-owned lifetime with no startup deadline.
    ///
    /// # Errors
    /// Reports cancellation, deadline expiry or inability to start the worker.
    pub async fn start(
        host: LocalHost,
        registry: TaskRegistry,
        startup: Option<&ActivityLifetime>,
    ) -> Result<Self> {
        check_startup(startup)?;
        let (commands, receiver) = mpsc::channel();
        let (cancel, cancellation) = watch::channel(false);
        let lifetime = ActivityLifetime {
            deadline: None,
            cancellation,
        };
        let (done, finished) = watch::channel(None);
        let (started, handshake) = oneshot::channel();
        // Do not touch preloaded work if the caller drops the startup future
        // or its context expires while the thread is starting.
        let (admit, admission) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("durabletask-local".into())
            .spawn(move || {
                if started.send(()).is_err() || admission.recv().is_err() {
                    return;
                }
                let outcome = dispatch(host, registry, lifetime, receiver);
                let _ = done.send_replace(Some(outcome));
            })
            .map_err(|e| Status::internal(e.to_string()))?;
        ready(startup, handshake).await?;
        check_startup(startup)?;
        admit
            .send(())
            .map_err(|_| Status::internal("local worker failed to start"))?;
        Ok(Self {
            commands: Some(commands),
            cancel,
            finished,
            worker: Some(worker),
        })
    }

    /// Run a short synchronous host operation between deliveries. Use this
    /// for management, event delivery or logical clock updates. A submitted
    /// operation can still commit after the caller drops the response future.
    ///
    /// # Errors
    /// Returns a dispatch error or rejects intake once shutdown starts.
    pub async fn access<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut LocalHost) -> T + Send + 'static,
    ) -> Result<T> {
        let commands = self
            .commands
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("local host closing"))?;
        let (reply, response) = oneshot::channel();
        commands
            .send(Box::new(move |host| {
                let _ = reply.send(action(host));
            }))
            .map_err(|_| self.stopped())?;
        response.await.map_err(|_| self.stopped())
    }

    fn stopped(&self) -> Status {
        self.finished
            .borrow()
            .as_ref()
            .and_then(|result| result.as_ref().err())
            .cloned()
            .unwrap_or_else(|| Status::unavailable("local worker stopped"))
    }

    /// Schedule a registered orchestration and return its execution ID.
    ///
    /// # Errors
    /// Propagates host and request validation errors.
    pub async fn schedule(&self, request: CreateInstanceRequest) -> Result<String> {
        self.access(move |host| host.start(request))
            .await?
            .map_err(|code| Status::new(code, "local scheduler operation failed"))
    }

    /// Observe the current instance until it reaches a terminal status.
    /// Subscription and metadata capture run together to avoid lost wakeups.
    ///
    /// # Errors
    /// Reports an unknown instance or loss of the worker before completion.
    pub async fn wait_for_completion(&self, id: &str) -> Result<OrchestrationState> {
        loop {
            let id = id.to_owned();
            let (state, mut changes) = self
                .access(move |host| (host.metadata(&id), host.subscribe_work()))
                .await?;
            let state =
                state.map_err(|code| Status::new(code, "local scheduler operation failed"))?;
            if matches!(
                state.orchestration_status(),
                OrchestrationStatus::Completed
                    | OrchestrationStatus::Terminated
                    | OrchestrationStatus::Canceled
                    | OrchestrationStatus::Failed
            ) {
                return Ok(state);
            }
            changes.changed().await.map_err(|_| self.stopped())?;
        }
    }

    /// Stop intake and finish the admitted delivery. At the deadline request
    /// cooperative activity cancellation and return immediately. A subsequent
    /// close can join the worker once the handler returns. Dropping a pending
    /// close leaves intake closed and does not force cancellation.
    ///
    /// # Errors
    /// Reports deadline expiry, worker panic or a dispatch failure.
    pub async fn close(&mut self, deadline: Instant) -> Result<()> {
        drop(self.commands.take());
        let outcome = match timeout_at(deadline, self.finished.wait_for(Option::is_some)).await {
            Err(_) => {
                self.cancel.send_replace(true);
                return Err(Status::deadline_exceeded("local host drain expired"));
            }
            Ok(Ok(status)) => (*status).clone(),
            Ok(Err(_)) => None,
        };
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| Status::internal("local worker panicked"))?;
        }
        outcome.unwrap_or_else(|| Err(Status::internal("local worker exited without a result")))
    }
}

impl Drop for RunningHost {
    fn drop(&mut self) {
        drop(self.commands.take());
        if self.worker.is_some() {
            self.cancel.send_replace(true);
        }
    }
}
