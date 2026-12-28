// Microsoft durabletask-go TestDTSContinueAsNewSameNewEventsBatch.
use super::*;
use durabletask::worker_options::Registry;

struct Worker {
    io: Client,
    stream: <Client as WorkerIntake>::Stream,
}

impl Worker {
    async fn open() -> Result<Self> {
        let mut io = emulator().await?;
        let subscription = automatic().prepare(Registry {
            orchestrations: &[(ORCH, "")],
            ..Default::default()
        })?;
        let stream = io
            .open(
                &Uuid::new_v4().to_string(),
                subscription.request(),
                WorkerPolicy::default(),
            )
            .await?;
        Ok(Self { io, stream })
    }

    async fn receive(&mut self, id: &str) -> Result<wire::WorkItem> {
        loop {
            let item = Client::receive(&mut self.stream, WorkerPolicy::default())
                .await?
                .context("batch worker stream closed")?;
            match &item.request {
                Some(Request::HealthPing(_)) => continue,
                Some(Request::OrchestratorRequest(req)) => {
                    ensure!(req.instance_id == id && !item.completion_token.is_empty());
                    return Ok(item);
                }
                _ => bail!("unexpected batch delivery"),
            }
        }
    }

    async fn turn(&mut self, id: &str) -> Result<(wire::OrchestratorRequest, String)> {
        let item = self.receive(id).await?;
        let Some(Request::OrchestratorRequest(req)) = item.request else {
            bail!("missing orchestration")
        };
        // Streaming replaces inline history. Check both sources.
        unprocessed(&req.past_events)?;
        let req = WorkerIo::history(
            &mut self.io,
            req,
            WorkerLimits::default(),
            WorkerPolicy::default(),
        )
        .await?;
        Ok((req, item.completion_token))
    }

    async fn complete(
        &mut self,
        mut reply: wire::OrchestratorResponse,
        token: String,
    ) -> Result<()> {
        ensure!(reply.num_events_processed.is_none());
        reply.completion_token = token;
        self.io.settle(Settlement::Orchestration(reply)).await
    }
}

fn unprocessed(events: &[wire::HistoryEvent]) -> Result<()> {
    ensure!(
        events.iter().all(|e| !matches!(
            e.event_type,
            Some(
                Event::TimerFired(_)
                    | Event::EventRaised(_)
                    | Event::ExecutionSuspended(_)
                    | Event::ExecutionResumed(_)
            )
        )),
        "batch already processed or suspended"
    );
    Ok(())
}

fn admit(
    req: &wire::OrchestratorRequest,
    original: &str,
    timer: &wire::OrchestratorAction,
    expected: &[String],
) -> Result<()> {
    ensure!(req.execution_id.as_deref() == Some(original));
    let Some(Action::CreateTimer(created)) = &timer.orchestrator_action_type else {
        bail!("initial action was not a timer")
    };
    unprocessed(&req.past_events)?;
    let mut fired = false;
    for e in &req.new_events {
        match &e.event_type {
            Some(Event::TimerFired(t)) => {
                ensure!(!fired && t.timer_id == timer.id && t.fire_at == created.fire_at);
                fired = true;
            }
            Some(Event::EventRaised(_)) => ensure!(fired, "signal before timer"),
            Some(Event::ExecutionSuspended(_) | Event::ExecutionResumed(_)) => {
                bail!("suspended batch")
            }
            _ => {}
        }
    }
    let actual = raised(&req.new_events)?;
    ensure!(
        fired && actual == expected,
        "BATCH_NOT_EXERCISED: timer={fired}, signals={actual:?}"
    );
    Ok(())
}

#[tokio::test]
async fn continue_as_new_same_new_events_batch() -> Result<()> {
    isolated(async |client| {
        let tasks = signal_workflow()?;
        let mut a = Worker::open().await?;
        let id = start(client, ORCH, None, json!(0)).await?;
        let (initial, token) = a.turn(&id).await?;
        let original = execution(&initial.new_events)?.to_owned();
        ensure!(!original.is_empty());
        let reply = tasks.executor().orchestrate(initial)?;
        let [timer] = reply.actions.as_slice() else {
            bail!("expected only the timer")
        };
        let timer = timer.clone();
        a.complete(reply, token).await?;

        // Keep A's timer lease unexecuted until all six raises and B's subscription succeed.
        let held = a.receive(&id).await?;
        let Some(Request::OrchestratorRequest(req)) = &held.request else {
            bail!("missing leased timer")
        };
        admit(req, &original, &timer, &[])?;
        let mut expected = Vec::new();
        for (name, value) in queued_signals(&id) {
            client.raise_event(&id, name, Some(json!(value))).await?;
            expected.push(format!("{name}={value}"));
        }
        let mut b = Worker::open().await?;
        a.io.settle(Settlement::Abandon(held)).await?;
        drop(a);

        let (batch, token) = b.turn(&id).await?;
        admit(&batch, &original, &timer, &expected)?;
        ensure!(execution(&batch.past_events)? == original);
        ensure!(batch.past_events.iter().any(
            |e| e.event_id == timer.id && matches!(e.event_type, Some(Event::TimerCreated(_)))
        ));
        let reply = tasks.executor().orchestrate(batch)?;
        ensure!(terminal(&reply)? == Some(Status::ContinuedAsNew));
        let Some(Action::CompleteOrchestration(end)) = reply
            .actions
            .last()
            .and_then(|a| a.orchestrator_action_type.as_ref())
        else {
            bail!("missing rollover")
        };
        ensure!(
            end.carryover_events.len() == expected.len()
                && raised(&end.carryover_events)? == expected,
            "incorrect carryover"
        );
        b.complete(reply, token).await?;

        let (next, token) = b.turn(&id).await?;
        let generation = execution(&next.new_events)?.to_owned();
        ensure!(!generation.is_empty() && generation != original);
        ensure!(raised(&next.new_events)? == expected);
        let reply = tasks.executor().orchestrate(next)?;
        ensure!(
            terminal(&reply)? == Some(Status::Completed),
            "signals not consumed in the new generation"
        );
        b.complete(reply, token).await?;
        let row = client.wait(&id, WAIT).await?;
        check(&row, &id, Status::Completed)?;
        ensure!(row.execution_id.as_deref() == Some(generation.as_str()));
        ensure!(
            row.decode_output::<Value>()? == Some(json!({"received":expected,"deadline":false}))
        );
        client.purge_orchestration_state(&id, None).await?;
        Ok(())
    })
    .await
}
