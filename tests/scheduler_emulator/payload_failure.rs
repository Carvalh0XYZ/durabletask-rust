//! Microsoft durabletask-go/tests/durabletaskscheduler/dts_large_payload_failure_test.go.
use super::{
    Arc, AtomicUsize, BUDGET, Client, Event, HistoryQuery, SeqCst, Status, Uuid, WAIT, WorkerExit,
    check, emulator, isolate, start_request, timeout, wire, worker_run,
};
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Context, EntityId, VersionMatch, Workflow,
    activity_context::ActivityCall,
    failure_properties::DurableError,
    local_host::entity_call_failure,
    payload::{MemoryStore, PayloadCodec, PayloadError},
    resilience::WorkerPolicy,
    streamed_history::WorkerLimits,
    task_cancel::Scopes,
    task_registry::TaskRegistry,
    wire::work_item::Request,
    worker_completion::{self, Delivery},
    worker_filters::{Admission, Mismatch, Outcome, Settlement, TaskVersions, WorkerIntake},
    worker_options::{Filters, Registry, Selection, WorkerOptions},
};
use serde_json::{Value, json};

#[tokio::test]
async fn reject_before_hydration_then_complete_on_matching_worker() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(BUDGET, async {
        let mut client = emulator().await?;
        let store = MemoryStore::default();
        let input = json!("x".repeat(64));
        let id = start(&mut client, &store, 1024, ECHO, Some(input.clone())).await?;
        let small = PayloadCodec::new(Some(&store), 16, 32)?;
        {
            let mut old = emulator().await?;
            // Subscribe by name across versions. Only local admission can reject v2.
            let mut filters = Filters::default();
            filters
                .named
                .orchestrations
                .push(wire::OrchestrationFilter::new(ECHO, &[]));
            filters.reject_activities = true;
            filters.reject_entities = true;
            let mut opts = options(Selection::Explicit(filters));
            // Request inline history so a history fetch failure cannot cause the abandonment.
            opts.capabilities.clear();
            let admission =
                Admission::with_payloads(opts, Registry::default(), Some(strict("1.0")), &small)?;
            let mut stream = old
                .open(
                    &Uuid::new_v4().to_string(),
                    admission.subscription.request(),
                    WorkerPolicy::default(),
                )
                .await?;
            let item = Client::receive(&mut stream, WorkerPolicy::default())
                .await?
                .context("old worker stream ended")?;
            let Some(Request::OrchestratorRequest(req)) = &item.request else {
                bail!("expected owned v2 delivery")
            };
            ensure!(req.instance_id == id && !req.requires_history_streaming);
            ensure!(
                req.entity_parameters
                    .as_ref()
                    .is_none_or(|p| p.entity_message_reorder_window
                        == Some(prost_types::Duration::default())),
                "unsupported reorder window could reject the task before version matching"
            );
            let started = req
                .new_events
                .iter()
                .chain(&req.past_events)
                .find_map(|event| match &event.event_type {
                    Some(Event::ExecutionStarted(start)) => Some(start),
                    _ => None,
                })
                .context("missing leased start")?;
            ensure!(started.name == ECHO && started.version.as_deref() == Some(VERSION));
            let outcome = admission
                .dispatch(&mut old, item, async |_| {
                    bail!("old worker entered payload execution")
                })
                .await?;
            ensure!(outcome == Outcome::Abandoned);
        }
        let row = client
            .get(&id, true)
            .await?
            .context("instance lost on rejection")?;
        ensure!(row.orchestration_status != i32::from(Status::Failed));
        ensure!(row.version.as_deref() == Some(VERSION));
        // A descriptor larger than this reader's maximum fails validation before download.
        let mut field = row.input;
        ensure!(field.is_some() && field != Some(input.to_string()));
        ensure!(matches!(
            small.hydrate_async(&mut field).await,
            Err(PayloadError::InvalidReference)
        ));
        PayloadCodec::new(Some(&store), 16, 1024)?
            .hydrate_async(&mut field)
            .await?;
        ensure!(field == Some(input.to_string()));
        let handlers = Handlers::new()?;
        serve(&store, 1024, &handlers, async {
            let done = wait(&mut client, &store, 1024, &id).await?;
            check(&done, &id, Status::Completed)?;
            ensure!(done.decode_output::<Value>()? == Some(input));
            client.purge_orchestration_state(&id, None).await?;
            Ok(())
        })
        .await
    })
    .await?
}

#[tokio::test]
async fn permanent_results_fail_once_without_batch_redelivery() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(BUDGET, async {
        let mut client = emulator().await?;
        let store = MemoryStore::default();
        let handlers = Handlers::new()?;
        serve(&store, 256, &handlers, async {
            let caller = start(&mut client, &store, 256, Handlers::NAME, None).await?;
            let output = start(&mut client, &store, 256, OUTPUT, None).await?;
            let done = wait(&mut client, &store, 256, &caller).await?;
            check(&done, &caller, Status::Completed)?;
            ensure!(done.decode_output::<Value>()? == Some(json!([PERMANENT, PERMANENT])));
            failed(&wait(&mut client, &store, 256, &output).await?, &output)?;
            for id in [&caller, &output] {
                client.purge_orchestration_state(id, None).await?;
            }
            Ok(())
        })
        .await?;
        ensure!(handlers.entities.load(SeqCst) == 1);
        ensure!(handlers.activities.load(SeqCst) == 1);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn permanent_activity_input_releases_granted_lock_for_next_owner() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(BUDGET, async {
        let mut client = emulator().await?;
        let store = MemoryStore::default();
        let handlers = Handlers::new()?;
        serve(&store, 256, &handlers, async {
            for name in [HOLDER, LEGACY] {
                let holder = start(&mut client, &store, 256, name, None).await?;
                failed(&wait(&mut client, &store, 256, &holder).await?, &holder)?;
                let next = start(&mut client, &store, 256, NEXT, None).await?;
                let done = wait(&mut client, &store, 256, &next).await?;
                check(&done, &next, Status::Completed)?;
                ensure!(done.decode_output::<String>()?.as_deref() == Some("locked"));
                for id in [&holder, &next] {
                    let history = client.history(id, &HistoryQuery::new("", 0, 0)?).await?;
                    let mut events = Vec::new();
                    for event in history.events {
                        match event.event_type {
                            Some(Event::EntityLockRequested(_)) => events.push("request"),
                            Some(Event::EntityLockGranted(_)) => events.push("grant"),
                            Some(Event::EntityUnlockSent(release)) => {
                                ensure!(
                                    release.target_instance_id.as_deref()
                                        == Some(handlers.target.to_string().as_str())
                                );
                                events.push("release");
                            }
                            Some(Event::TaskScheduled(_)) => {
                                bail!("invalid activity was scheduled")
                            }
                            _ => {}
                        }
                    }
                    ensure!(
                        events == ["request", "grant", "release"],
                        "unexpected lock history {events:?}"
                    );
                    client.purge_orchestration_state(id, None).await?;
                }
            }
            Ok(())
        })
        .await?;
        ensure!(handlers.activities.load(SeqCst) == 0);
        ensure!(handlers.legacy_locks.load(SeqCst) > 0);
        Ok(())
    })
    .await?
}

const VERSION: &str = "2.0";
const ECHO: &str = "RustPayloadEcho";
const HOLDER: &str = "RustPayloadHolder";
const LEGACY: &str = "RustPayloadLegacyHolder";
const NEXT: &str = "RustPayloadNext";
const OUTPUT: &str = "RustPayloadOutput";
const ENTITY: &str = "rustpayloadentity";
const ACTIVITY: &str = "RustPayloadActivity";
const PERMANENT: &str = "LargePayloadPermanentFailure";

fn failed(row: &wire::OrchestrationState, id: &str) -> Result<()> {
    check(row, id, Status::Failed)?;
    let details = row
        .failure_details
        .as_ref()
        .context("missing permanent failure")?;
    ensure!(
        details.error_type == PERMANENT && details.is_non_retriable,
        "unexpected failure {details}"
    );
    Ok(())
}
async fn start(
    client: &mut Client,
    store: &MemoryStore,
    max: usize,
    name: &str,
    input: Option<Value>,
) -> Result<String> {
    let id = Uuid::new_v4().to_string();
    let request = start_request(&id, name, Some(VERSION), input)?;
    let accepted = PayloadCodec::new(Some(store), 16, max)?
        .client(client)
        .schedule(request)
        .await?;
    ensure!(accepted == id);
    Ok(id)
}
async fn wait(
    client: &mut Client,
    store: &MemoryStore,
    max: usize,
    id: &str,
) -> Result<wire::OrchestrationState> {
    PayloadCodec::new(Some(store), 16, max)?
        .client(client)
        .wait(id, WAIT)
        .await
}

struct Handlers {
    target: EntityId,
    activities: AtomicUsize,
    entities: AtomicUsize,
    legacy_locks: AtomicUsize,
}

impl Workflow for Handlers {
    const NAME: &'static str = "RustPayloadCaller";
    const VERSION: &'static str = self::VERSION;
    const ACTIVITIES: &'static [&'static str] = &[ACTIVITY];

    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let Err(error) = ctx.call_entity(&self.target, "run", None) else {
            bail!("oversized entity result succeeded")
        };
        let Some(entity) = entity_call_failure(&error) else {
            return Err(error);
        };
        ensure!(entity.is_non_retriable);
        let mut scopes = Scopes::new(ctx)?;
        let task = scopes.start_activity(&scopes.root(), ACTIVITY, &ActivityCall::default())?;
        let Err(fault) = scopes.wait(&task) else {
            bail!("oversized activity result succeeded")
        };
        let Some(DurableError::TaskFailed { details, .. }) = fault.downcast_ref::<DurableError>()
        else {
            return Err(fault);
        };
        ensure!(details.is_non_retriable);
        Ok(json!([entity.error_type, details.error_type]))
    }

    fn activity(&self, _: &str, _: i32, name: &str, _: Value) -> Result<Value> {
        ensure!(name == ACTIVITY);
        self.activities.fetch_add(1, SeqCst);
        Ok(json!("x".repeat(512)))
    }
}

impl Handlers {
    fn new() -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            target: EntityId::new(ENTITY, &Uuid::new_v4().to_string())?,
            activities: AtomicUsize::new(0),
            entities: AtomicUsize::new(0),
            legacy_locks: AtomicUsize::new(0),
        }))
    }
    fn registry(self: &Arc<Self>) -> Result<TaskRegistry> {
        let mut tasks = TaskRegistry::default();
        let entity = Arc::clone(self);
        tasks.add_entity(
            ENTITY,
            Some(Box::new(move |ctx| {
                ensure!(ctx.operation() == "run");
                entity.entities.fetch_add(1, SeqCst);
                Ok(Some(json!("x".repeat(512))))
            })),
        )?;
        let caller = Arc::clone(self);
        tasks.add_orchestrator(
            Self::NAME,
            VERSION,
            Self::ACTIVITIES,
            Some(Box::new(move |o, input| caller.run(o.context, input))),
        )?;
        tasks.add_orchestrator(ECHO, VERSION, &[], Some(Box::new(|_, input| Ok(input))))?;
        tasks.add_orchestrator(
            OUTPUT,
            VERSION,
            &[],
            Some(Box::new(|_, _| Ok(json!("x".repeat(512))))),
        )?;
        for (name, holder) in [(HOLDER, true), (LEGACY, true), (NEXT, false)] {
            let target = self.target.clone();
            tasks.add_orchestrator(
                name,
                VERSION,
                Self::ACTIVITIES,
                Some(Box::new(move |o, _| {
                    {
                        let mut scopes = Scopes::new(o.context)?;
                        scopes.lock_entities(
                            &scopes.root(),
                            std::slice::from_ref(&target),
                            None,
                        )?;
                    }
                    if holder {
                        return o.call_activity(ACTIVITY, &"x".repeat(512), None);
                    }
                    Ok(json!("locked"))
                })),
            )?;
        }
        Ok(tasks)
    }
}

fn strict(worker: &str) -> TaskVersions<'_> {
    TaskVersions {
        strategy: VersionMatch::Strict,
        worker,
        failure: Mismatch::Reject,
    }
}
fn options(selection: Selection) -> WorkerOptions {
    WorkerOptions {
        selection,
        orchestrations: 1,
        activities: 1,
        entities: 1,
        retry_attempts: 1,
        ..Default::default()
    }
}

// DTS records native lock events only. Give the worker the history that the legacy
// protocol keeps for them, with the request in the payload store. The scheduler and
// the entity still hold the real lock.
async fn legacy_locks(
    req: &mut wire::OrchestratorRequest,
    handlers: &Handlers,
    codec: &PayloadCodec<'_, MemoryStore>,
) -> Result<()> {
    let legacy = req
        .past_events
        .iter()
        .chain(&req.new_events)
        .any(|e| matches!(&e.event_type, Some(Event::ExecutionStarted(s)) if s.name == LEGACY));
    if !legacy {
        return Ok(());
    }
    for event in req.past_events.iter_mut().chain(&mut req.new_events) {
        let recorded = match &event.event_type {
            Some(Event::EntityLockRequested(lock)) => {
                let body = json!({"id":lock.critical_section_id,"lockset":lock.lock_set});
                let mut input = Some(body.to_string());
                codec
                    .externalize_async(&mut input, Some(&req.instance_id))
                    .await?;
                ensure!(
                    input != Some(body.to_string()),
                    "lock request stayed inline"
                );
                handlers.legacy_locks.fetch_add(1, SeqCst);
                Event::EventSent(wire::EventSentEvent {
                    instance_id: lock.lock_set.first().context("empty lock set")?.clone(),
                    name: "op".into(),
                    input,
                })
            }
            Some(Event::EntityLockGranted(grant)) => Event::EventRaised(wire::EventRaisedEvent {
                name: grant.critical_section_id.clone(),
                input: None,
            }),
            _ => continue,
        };
        event.event_type = Some(recorded);
    }
    Ok(())
}

// Admission restores streamed history and checks routing before this callback.
// Keep the production completion paths responsible for offloading, rollback,
// lock synthesis and the original completion token.
async fn execute(
    item: wire::WorkItem,
    tasks: &TaskRegistry,
    handlers: &Handlers,
    codec: &PayloadCodec<'_, MemoryStore>,
) -> Result<Settlement> {
    let token = item.completion_token;
    let limits = WorkerLimits::default();
    let delivery = match item.request.context("missing payload work")? {
        Request::OrchestratorRequest(mut req) => {
            legacy_locks(&mut req, handlers, codec).await?;
            worker_completion::orchestration(codec, req, token, limits, |req| {
                tasks.executor().orchestrate(req)
            })
            .await
        }
        Request::ActivityRequest(req) => {
            worker_completion::activity(codec, handlers, req, token, limits).await
        }
        Request::EntityRequestV2(req) => {
            worker_completion::entity(
                codec,
                Some(req),
                token,
                limits.completion_bytes(),
                |batch| tasks.executor().entity(batch, String::new()).map(Some),
            )
            .await
        }
        Request::EntityRequest(batch) => {
            return Ok(Settlement::Entity(
                codec
                    .entity_response(
                        batch,
                        Vec::new(),
                        token,
                        limits.completion_bytes(),
                        async |batch, _| tasks.executor().entity(batch, String::new()),
                    )
                    .await?,
            ));
        }
        Request::HealthPing(_) => bail!("heartbeat reached executor"),
    };
    Ok(match delivery {
        Delivery::Activity(reply) => Settlement::Activity(reply),
        Delivery::Orchestration(reply) => Settlement::Orchestration(reply.response),
        Delivery::Entity(reply) => Settlement::Entity(reply),
        Delivery::Abandon(_, error) => return Err(error),
    })
}

async fn serve(
    store: &MemoryStore,
    max: usize,
    handlers: &Arc<Handlers>,
    scenario: impl Future<Output = Result<()>>,
) -> Result<()> {
    let mut worker = emulator().await?;
    let codec = PayloadCodec::new(Some(store), 16, max)?;
    let tasks = handlers.registry()?;
    let registry = Registry {
        orchestrations: &[
            (Handlers::NAME, VERSION),
            (ECHO, VERSION),
            (OUTPUT, VERSION),
            (HOLDER, VERSION),
            (LEGACY, VERSION),
            (NEXT, VERSION),
        ],
        activities: &[(ACTIVITY, VERSION)],
        entities: &[ENTITY],
    };
    let admission = Admission::with_payloads(
        options(Selection::Automatic),
        registry,
        Some(strict(VERSION)),
        &codec,
    )?;
    let (run, handle) = worker_run();
    let worker_id = Uuid::new_v4().to_string();
    let mut unexpected = None;
    let drive = admission.run(
        &mut worker,
        &worker_id,
        run,
        async |item| execute(item, &tasks, handlers, &codec).await,
        |outcome| {
            if matches!(outcome, Outcome::Executed | Outcome::Heartbeat) {
                true
            } else {
                unexpected = Some(outcome);
                false
            }
        },
    );
    let manage = async {
        let result = scenario.await;
        handle.stop();
        result
    };
    let (drive_result, scenario_result) = tokio::join!(drive, manage);
    drive_result?;
    ensure!(
        unexpected.is_none(),
        "unexpected worker settlement {unexpected:?}"
    );
    ensure!(handle.wait().await == WorkerExit::Drained);
    scenario_result
}
