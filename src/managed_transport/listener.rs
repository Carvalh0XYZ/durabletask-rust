//! Sequential, lease-aware intake for a single workflow and its activities.
//! Completion retries reuse the frozen response and never re-run user code.
use super::*;
use crate::{
    Workflow,
    streamed_history::WorkerLimits,
    wire::work_item::Request as Item,
    worker_completion::{self, Delivery, Lease},
    worker_options::WorkerSubscription,
};

struct Intake {
    generation: Arc<ChannelGeneration>,
    stream: ManagedStream<WorkItem>,
    owned_completions: Vec<Arc<ChannelGeneration>>,
    next: std::sync::atomic::AtomicUsize,
}
pub(super) struct Slot {
    intake: tokio::sync::Mutex<Option<Intake>>,
    stopped: watch::Sender<bool>,
}
impl Slot {
    pub(super) async fn stop(&self) {
        self.stopped.send_replace(true);
        self.intake.lock().await.take();
    }
}

/// The disposition of one delivery. Reconnected means the scheduler must
/// decide whether to redeliver the original work under a new token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Abandoned,
    Reconnected,
}

pub struct Listener {
    pub(super) activity_count: Option<super::sandbox::ActivityCount>,
    owner: ManagedTransport,
    borrowed: Option<ManagedTransport>,
    subscription: WorkerSubscription,
    slot: Arc<Slot>,
    recovery_error: Option<anyhow::Error>,
}
impl ManagedTransport {
    /// Attach intake to this channel. A management client requires an independently
    /// opened completion connection to the same endpoint and hub. A worker may
    /// instead rotate settlement RPCs across three dedicated channels.
    ///
    /// # Errors
    /// Rejects mismatched connections, duplicate listeners and unavailable services.
    pub async fn listen(
        &self,
        subscription: WorkerSubscription,
        completion: Option<Self>,
    ) -> Result<Listener> {
        let generation = self.current()?;
        if let Some(other) = &completion {
            let target = other.current()?;
            ensure!(
                !Arc::ptr_eq(&self.state, &other.state),
                "intake and completion require separate connections"
            );
            ensure!(
                generation.1.same_destination(&target.1) && generation.0.hub == target.0.hub,
                "completion endpoint or hub mismatch"
            );
            ensure!(
                self.role == RpcRole::Client && other.role == RpcRole::Client,
                "borrowed completion requires client connections"
            );
        } else {
            ensure!(
                self.role == RpcRole::Worker,
                "client listeners require separate connections"
            );
        }
        let slot = Arc::new(Slot {
            intake: tokio::sync::Mutex::new(None),
            stopped: watch::channel(false).0,
        });
        {
            let mut state = self.state.lock().unwrap();
            ensure!(state.current.is_some(), "transport closed");
            ensure!(
                state
                    .listener
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .is_none_or(|s| *s.stopped.borrow()),
                "listener already running"
            );
            state.listener = Some(Arc::downgrade(&slot));
        }
        let listener = Listener {
            activity_count: None,
            recovery_error: None,
            owner: self.clone(),
            borrowed: completion,
            subscription,
            slot,
        };
        let mut stop = listener.slot.stopped.subscribe();
        let mut intake = listener.slot.intake.lock().await;
        *intake = Some(tokio::select! {
            biased;
            _=stop.wait_for(|v|*v)=>anyhow::bail!("listener stopped"),
            opened=listener.open(generation,self.role==RpcRole::Client)=>opened?,
        });
        drop(intake);
        Ok(listener)
    }
}
// If a step is dropped before handing the stream back, retire the listener.
struct InFlight<'a> {
    stop: &'a watch::Sender<bool>,
    returned: bool,
}
impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if !self.returned {
            self.stop.send_replace(true);
        }
    }
}
// Conversion can expand a successful value or an error beyond the original
// inline limit. Never submit an oversized converted envelope.
fn converted_activity(mut response: ActivityResponse, limits: WorkerLimits) -> Delivery {
    if response.encoded_len() > limits.completion_bytes() {
        response.result = None;
        response.failure_details = Some(TaskFailureDetails {
            error_type: "ActivityResponseTooLarge".into(),
            error_message: "converted activity response exceeds the worker completion limit".into(),
            is_non_retriable: true,
            ..Default::default()
        });
        if response.encoded_len() > limits.completion_bytes() {
            return Delivery::Abandon(
                Lease::Activity(response.completion_token),
                anyhow::anyhow!("activity failure exceeds completion limit"),
            );
        }
    }
    Delivery::Activity(response)
}

impl Listener {
    /// Last transient intake or unconfirmed settlement error, retained across reconnect.
    pub fn recovery_error(&self) -> Option<&anyhow::Error> {
        self.recovery_error.as_ref()
    }
    pub fn running(&self) -> bool {
        !*self.slot.stopped.borrow()
    }
    pub async fn stop(&self) {
        self.slot.stop().await;
    }
    async fn open(&self, generation: Arc<ChannelGeneration>, handshake: bool) -> Result<Intake> {
        if handshake {
            timeout(
                self.subscription.hello,
                self.owner
                    .dispatch(&generation, "Hello", (), async |client, req| {
                        client.rpc.hello(req).await
                    }),
            )
            .await??;
        }
        let stream = timeout(
            self.subscription.idle,
            self.owner.dispatch_stream(
                &generation,
                "GetWorkItems",
                self.subscription.request(),
                async |client, req| client.rpc.get_work_items(req).await,
            ),
        )
        .await??;
        let owned_completions = if let Some(other) = &self.borrowed {
            other.current()?;
            Vec::new()
        } else {
            // Match the owned worker default in durabletask-go/client/grpc_worker.go.
            // A redial retains the provider but creates a fresh token cache.
            (0..3)
                .map(|_| generation.redial())
                .collect::<Result<Vec<_>>>()?
        };
        Ok(Intake {
            generation,
            stream,
            owned_completions,
            next: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Execute and settle the next non-heartbeat item. Use a subscription scoped
    /// to this workflow. Cancellation retires the stream and its unconfirmed leases.
    ///
    /// # Errors
    /// Returns intake, history and reconnect failures. The caller may stop and
    /// start a new listener after an error.
    pub async fn step(&mut self, workflow: &impl Workflow) -> Result<Outcome> {
        let mut stopped = self.slot.stopped.subscribe();
        let mut slot = self.slot.intake.lock().await;
        let mut intake = slot.take().context("listener stopped")?;
        let mut inflight = InFlight {
            stop: &self.slot.stopped,
            returned: false,
        };
        let item = loop {
            let next = tokio::select! {
                biased;
                _=stopped.wait_for(|v|*v)=>anyhow::bail!("listener stopped"),
                item=timeout(self.subscription.idle,intake.stream.message())=>match item? {
                    Ok(item)=>item.context("intake stream ended")?,
                    Err(status) if crate::worker_filters::retryable_status(&status,crate::worker_filters::RetryScope::Intake)=>{
                        self.recovery_error=Some(status.into());
                        break None;
                    }
                    Err(status)=>return Err(status.into()),
                },
            };
            if !matches!(next.request, Some(Item::HealthPing(_))) {
                break Some(next);
            }
        };
        if let Some(item) = item {
            let delivery = self.prepare(&intake, workflow, item).await?;
            let result = self.settle(&intake, delivery).await;
            if !self.running() {
                return result;
            }
            match result {
                Ok(outcome) => {
                    *slot = Some(intake);
                    inflight.returned = true;
                    self.subscription.reconnect.reset();
                    return Ok(outcome);
                }
                Err(error) => self.recovery_error = Some(error),
            }
        }
        drop(intake);
        if let Some(other) = &self.borrowed {
            other.current()?;
        }
        let delay = self.subscription.reconnect.next_delay();
        let reconnect = async {
            sleep(delay).await;
            let generation = self.owner.current()?;
            let intake = match self.owner.role {
                RpcRole::Worker => generation.redial()?,
                RpcRole::Client => generation,
            };
            self.open(intake, true).await
        };
        let opened = tokio::select! {
            biased;
            _=stopped.wait_for(|v|*v)=>anyhow::bail!("listener stopped"),
            result=reconnect=>result,
        };
        let opened = opened.context("cannot reopen worker intake")?;
        if self.owner.role == RpcRole::Worker {
            // Worker intake has a single owner. Publish only after Hello and
            // subscription succeed, and never revive a closed transport.
            let mut state = self.owner.state.lock().unwrap();
            let current = state.current.as_mut().context("managed transport closed")?;
            *current = opened.generation.clone();
        }
        *slot = Some(opened);
        inflight.returned = true;
        Ok(Outcome::Reconnected)
    }
    async fn prepare<W: Workflow>(
        &self,
        intake: &Intake,
        workflow: &W,
        item: WorkItem,
    ) -> Result<Delivery> {
        let token = item.completion_token;
        ensure!(!token.is_empty(), "missing completion token");
        let codec = PayloadCodec::disabled();
        let limits = WorkerLimits::default();
        let route = &self.subscription.routing;
        match item.request.context("missing delivery")? {
            Item::ActivityRequest(mut body) => {
                if body.version.is_none() && W::VERSION.is_empty() {
                    body.version = Some(String::new());
                }
                if body.version.as_deref() != Some(W::VERSION)
                    || !W::ACTIVITIES.contains(&body.name.as_str())
                    || !route.activity(&body.name, body.version.as_deref().unwrap_or_default())
                {
                    return Ok(Delivery::Abandon(
                        Lease::Activity(token),
                        anyhow::anyhow!("unregistered activity"),
                    ));
                }
                let _activity = self
                    .activity_count
                    .as_ref()
                    .map(super::sandbox::ActivityCount::enter);
                let converter = self.owner.settings.scheduler.converter.as_ref().or(self
                    .owner
                    .settings
                    .trailing
                    .converter
                    .as_ref());
                let Some(converter) = converter else {
                    return Ok(
                        worker_completion::activity(&codec, workflow, body, token, limits).await,
                    );
                };
                // Keep the worker's normal activity failure and panic handling.
                // Convert only at the wire boundary, before freezing the reply.
                match converter
                    .deserialize(body.input.as_deref())
                    .and_then(|v| v.into_typed())
                {
                    Ok(value) => body.input = value.map(|v| v.to_string()),
                    Err(error) => {
                        return Ok(converted_activity(
                            ActivityResponse {
                                instance_id: body
                                    .orchestration_instance
                                    .context("missing instance")?
                                    .instance_id,
                                task_id: body.task_id,
                                completion_token: token,
                                failure_details: Some(crate::replay::failure(error)),
                                ..Default::default()
                            },
                            limits,
                        ));
                    }
                }
                let delivery =
                    worker_completion::activity(&codec, workflow, body, token, limits).await;
                let Delivery::Activity(mut response) = delivery else {
                    return Ok(delivery);
                };
                if let Some(raw) = response.result.take() {
                    let encoded = serde_json::from_str::<Value>(&raw)
                        .map_err(anyhow::Error::from)
                        .and_then(|value| converter.serialize(Some(&value)));
                    match encoded {
                        Ok(result) => response.result = result,
                        Err(error) => {
                            response.failure_details = Some(crate::replay::failure(error))
                        }
                    }
                }
                Ok(converted_activity(response, limits))
            }
            Item::OrchestratorRequest(body) => {
                let mut client = intake.generation.0.clone();
                let policy = self
                    .owner
                    .settings
                    .worker_policy
                    .as_deref()
                    .copied()
                    .unwrap_or_default();
                // Assembly owns the per-chunk idle budget. Open once on the
                // leased intake generation, without management read retries.
                let body = limits
                    .assemble(body, policy, |body| async move {
                        let request = client.request(body).await?;
                        let response = self
                            .owner
                            .invoke(
                                &intake.generation,
                                "StreamInstanceHistory",
                                request,
                                async |request| client.rpc.stream_instance_history(request).await,
                            )
                            .await?;
                        Ok(ManagedStream::new(response))
                    })
                    .await?;
                let allowed = body
                    .past_events
                    .iter()
                    .chain(&body.new_events)
                    .find_map(|event| match &event.event_type {
                        Some(history_event::EventType::ExecutionStarted(start)) => Some(start),
                        _ => None,
                    })
                    .is_some_and(|start| {
                        let version = start.version.as_deref().unwrap_or_default();
                        start.name == W::NAME
                            && version == W::VERSION
                            && route.orchestration(&start.name, version)
                    });
                if !allowed {
                    return Ok(Delivery::Abandon(
                        Lease::Orchestration(token),
                        anyhow::anyhow!("unregistered orchestration"),
                    ));
                }
                Ok(
                    worker_completion::orchestration(&codec, body, token, limits, |request| {
                        crate::replay_turn(workflow, request)
                    })
                    .await,
                )
            }
            _ => anyhow::bail!("expected an orchestration or activity"),
        }
    }

    async fn settle(&self, intake: &Intake, delivery: Delivery) -> Result<Outcome> {
        let transport = self.borrowed.as_ref().unwrap_or(&self.owner);

        macro_rules! send {
            ($method:literal,$rpc:ident,$body:expr) => {{
                let frozen = $body;
                self.subscription
                    .retry_settlement(
                        $method,
                        async || {
                            // A borrowed lease lasts for one RPC, including when the
                            // owner replaces or closes its channel during the call.
                            let generation = if let Some(other) = &self.borrowed {
                                other.current()?
                            } else {
                                let pool = &intake.owned_completions;
                                let index = intake
                                    .next
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                pool[index % pool.len()].clone()
                            };
                            transport
                                .dispatch(
                                    &generation,
                                    $method,
                                    frozen.clone(),
                                    async |client, request| client.rpc.$rpc(request).await,
                                )
                                .await?;
                            Ok(())
                        },
                        async |delay| sleep(delay).await,
                    )
                    .await
            }};
        }
        let lease = match delivery.guard_locks(async |delay| sleep(delay).await).await {
            Delivery::Activity(body) => {
                let token = body.completion_token.clone();
                if send!("CompleteActivityTask", complete_activity_task, body).is_ok() {
                    return Ok(Outcome::Completed);
                }
                Lease::Activity(token)
            }
            Delivery::Orchestration(turn) => {
                let token = turn.response.completion_token.clone();
                if send!(
                    "CompleteOrchestratorTask",
                    complete_orchestrator_task,
                    turn.response
                )
                .is_ok()
                {
                    return Ok(Outcome::Completed);
                }
                Lease::Orchestration(token)
            }
            Delivery::Abandon(lease, _) => lease,
            Delivery::Entity(_) => anyhow::bail!("unexpected entity settlement"),
        };
        // DTS can mask an unsettled token as NotFound. Only a successful
        // abandonment confirms release on a still-open intake stream.
        match lease {
            Lease::Activity(completion_token) => send!(
                "AbandonTaskActivityWorkItem",
                abandon_task_activity_work_item,
                AbandonActivityTaskRequest { completion_token }
            )?,
            Lease::Orchestration(completion_token) => send!(
                "AbandonTaskOrchestratorWorkItem",
                abandon_task_orchestrator_work_item,
                AbandonOrchestrationTaskRequest { completion_token }
            )?,
            Lease::Entity(_) => anyhow::bail!("unexpected entity lease"),
        }
        Ok(Outcome::Abandoned)
    }
}
