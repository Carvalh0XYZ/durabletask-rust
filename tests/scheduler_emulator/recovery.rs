// Microsoft durabletask-go/tests/durabletaskscheduler failure, management and rewind cases.
use super::super::{Context, Workflow, run};
use super::*;
use durabletask::{
    activity_context::ActivityHost,
    failure_properties::DurableError,
    go_tracing::GoTracer,
    retry_policy::RetryPolicy,
    task_registry::ChildOptions,
    task_runtime::FailureCategory,
    tracing::Span,
    worker_filters::{Admission, Outcome},
    worker_options::Registry,
};
use std::cell::RefCell;

#[tokio::test]
async fn missing_activity_bypasses_retry_predicate() -> Result<()> {
    isolated(async |client| {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut tasks = TaskRegistry::default();
        tasks.add_orchestrator(
            "DTSMissingHost",
            "",
            &["DTSMissingActivity"],
            Some(Box::new(move |ctx, _| {
                let observed = observed.clone();
                let policy = RetryPolicy {
                    max_attempts: 3,
                    initial_retry_interval_ns: 10_000_000,
                    backoff_coefficient: 1.0,
                    handle: Some(Arc::new(move |_| {
                        observed.fetch_add(1, SeqCst);
                        true
                    })),
                    ..Default::default()
                };
                ctx.context.call_activity_detailed("DTSMissingActivity", &ActivityCall::default(), &policy)
            })),
        )?;
        // No activity registration or service filter. The executor must handle a real unknown delivery.
        drive(
            Registry::default(),
            Selection::Unrestricted,
            |request| dispatch(&tasks, request),
            async |acks| {
                let id = start(client, "DTSMissingHost", None, Value::Null).await?;
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Failed)?;
                let details = row.failure_details.context("missing terminal failure")?;
                ensure!(details.is_non_retriable && details.is_caused_by(&["ActivityTaskNotFound"]));
                let inner = details.inner_failure.context("missing activity cause")?;
                let error = DurableError::TaskFailed {
                    name: "DTSMissingActivity".into(),
                    id: 0,
                    details: inner,
                };
                ensure!(error.category() == Some(FailureCategory::NotRegistered) && error.non_retriable());
                ensure!(calls.load(SeqCst) == 0, "retry predicate was consulted");
                let events = client.history(&id, &HistoryQuery::new("", 0, 0)?).await?.events;
                let scheduled = events
                    .iter()
                    .filter(|e| matches!(&e.event_type,Some(Event::TaskScheduled(t)) if t.name=="DTSMissingActivity"))
                    .count();
                ensure!(scheduled == 1);
                ensure!(!events.iter().any(|e| matches!(e.event_type, Some(Event::TimerCreated(_)))));
                let activity = acks.activity().await?;
                ensure!(activity.instance_id == id && activity.task_id == 0);
                ensure!(activity.failure_details.is_some_and(|f| f.error_type == "ActivityTaskNotFound" && f.is_non_retriable));
                client.purge_orchestration_state(&id, None).await?;
                Ok(())
            },
        )
        .await
    })
    .await
}

#[tokio::test]
async fn deep_failure_survives_activity_child_and_parent_settlements() -> Result<()> {
    isolated(async |client| {
        const LEAF: &str = "DTSFailureLeaf";
        const CHILD: &str = "DTSFailureChild";
        const PARENT: &str = "DTSFailureParent";
        let mut tasks = TaskRegistry::default();
        tasks.add_orchestrator(
            CHILD,
            "",
            &[LEAF],
            Some(Box::new(|ctx, _| {
                ctx.context.call_activity_detailed(
                    LEAF,
                    &ActivityCall::default(),
                    &RetryPolicy {
                        max_attempts: 1,
                        initial_retry_interval_ns: 1,
                        ..Default::default()
                    },
                )
            })),
        )?;
        tasks.add_orchestrator(
            PARENT,
            "",
            &[],
            Some(Box::new(|ctx, _| {
                let child = ChildOptions {
                    instance_id: Some(format!("{}-child", ctx.context.instance_id)),
                    ..Default::default()
                };
                ctx.call_child(CHILD, &child, None)
            })),
        )?;
        let registry = Registry {
            orchestrations: &[(PARENT, ""), (CHILD, "")],
            activities: &[(LEAF, "")],
            entities: &[],
        };
        drive(
            registry,
            Selection::Automatic,
            |request| match request {
                Request::ActivityRequest(req) => {
                    ensure!(req.name == LEAF);
                    let reply = ActivityHost::default().execute_detailed(req, |_, _| {
                        let mut leaf = wire::TaskFailureDetails::from_error_with_properties(
                            &anyhow::anyhow!("dts leaf boom"),
                            |_| Ok(json!({"code":"E11","attempts":4})),
                            |_| {},
                        );
                        leaf.error_type = "Contoso.DTSLeafError".into();
                        leaf.stack_trace = Some("Contoso.Leaf.Run(leaf.go:11)".into());
                        leaf.is_non_retriable = true;
                        Err(Box::new(leaf))
                    })?;
                    Ok(Settlement::Activity(reply))
                }
                other => dispatch(&tasks, other),
            },
            async |acks| {
                let id = start(client, PARENT, None, Value::Null).await?;
                let child_id = format!("{id}-child");
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Failed)?;
                let sent = acks.activity().await?;
                ensure!(sent.instance_id == child_id && sent.task_id == 0);
                let source = sent.failure_details.context("no activity failure")?;
                ensure!(source.stack_trace.is_some() && source.to_json_properties().is_some());
                let parent = row.failure_details.context("missing parent failure")?;
                ensure!(
                    parent.is_caused_by(&["Contoso.DTSLeafError"])
                        && parent.error_message.contains("dts leaf boom")
                );
                let child = task_cause(&parent, CHILD)?;
                let leaf = task_cause(child, LEAF)?;
                ensure!(
                    leaf.error_type == "Contoso.DTSLeafError"
                        && leaf.error_message == "dts leaf boom"
                );
                ensure!(leaf.is_non_retriable && leaf.inner_failure.is_none());
                if let Some(stack) = leaf.stack_trace.as_deref().filter(|s| !s.is_empty()) {
                    ensure!(stack == "Contoso.Leaf.Run(leaf.go:11)");
                } else {
                    eprintln!("DTS omitted activity stack");
                }
                if let Some(properties) = leaf.to_json_properties() {
                    ensure!(
                        properties["code"] == "E11" && properties["attempts"].as_f64() == Some(4.0)
                    );
                } else {
                    eprintln!("DTS omitted custom properties");
                }
                let row = client
                    .get(&child_id, true)
                    .await?
                    .context("missing child metadata")?;
                check(&row, &child_id, Status::Failed)?;
                let child = row.failure_details.context("missing child failure")?;
                ensure!(task_cause(&child, LEAF)?.error_type == "Contoso.DTSLeafError");
                client.purge_orchestration_state(&child_id, None).await?;
                client.purge_orchestration_state(&id, None).await?;
                Ok(())
            },
        )
        .await
    })
    .await
}

fn task_cause<'a>(
    frame: &'a wire::TaskFailureDetails,
    name: &str,
) -> Result<&'a wire::TaskFailureDetails> {
    ensure!(frame.error_type == "TaskFailedException" && frame.is_non_retriable);
    ensure!(frame.error_message.contains(&format!(
        "Task '{name}' (#0) failed with an unhandled exception"
    )));
    frame.inner_failure.as_deref().context("lost inner failure")
}

#[tokio::test]
async fn redundant_suspend_and_resume_preserve_execution_and_wait() -> Result<()> {
    run(async |s| {
        let done = s.start("done", json!("done")).await?;
        let completed = s.finished(&done, Status::Completed).await?;
        for result in [
            s.client.suspend(&done, Some("too late".into())).await,
            s.client.resume(&done, Some("still too late".into())).await,
        ] {
            if let Err(error) = result {
                ensure!(
                    error
                        .downcast_ref::<tonic::Status>()
                        .is_some_and(|status| matches!(
                            status.code(),
                            tonic::Code::FailedPrecondition | tonic::Code::InvalidArgument
                        )),
                    "unexpected management error {error:#}"
                );
            }
        }
        observe_state(
            &mut s.client,
            &done,
            Status::Completed,
            completed.execution_id.as_deref(),
            10,
            200,
        )
        .await?;
        s.output(&done, json!("done")).await?;
        let id = s.start("wait", json!({"listen":"release"})).await?;
        s.client.wait_started(&id, WAIT).await?;
        let running = s.state(&id, Status::Running).await?;
        for reason in ["no-op", "still a no-op"] {
            s.client.resume(&id, Some(reason.into())).await?;
        }
        observe_state(
            &mut s.client,
            &id,
            Status::Running,
            running.execution_id.as_deref(),
            10,
            200,
        )
        .await?;
        s.client
            .raise_event(&id, "release", Some(json!("released")))
            .await?;
        s.output(&id, json!("released")).await
    })
    .await
}

// Fixed observation windows from the upstream service contracts. Every sample
// must succeed. No retry or eventual-success fallback can conceal a transition.
async fn observe_state(
    client: &mut Client,
    id: &str,
    status: Status,
    pin: Option<&str>,
    samples: usize,
    ms: u64,
) -> Result<()> {
    let pin = pin
        .filter(|v| !v.is_empty())
        .context("missing execution ID")?;
    let mut ticks = tokio::time::interval(Duration::from_millis(ms));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    for _ in 0..samples {
        ticks.tick().await;
        let row = client
            .get(id, false)
            .await?
            .context("instance disappeared")?;
        check(&row, id, status)?;
        ensure!(
            row.execution_id.as_deref() == Some(pin),
            "execution changed"
        );
    }
    Ok(())
}

#[tokio::test]
async fn canceled_queue_stays_empty_while_rewound_execution_waits() -> Result<()> {
    isolated(async |client| {
        let repaired = Arc::new(AtomicBool::new(false));
        let ready = repaired.clone();
        let mut workflows = TaskRegistry::default();
        workflows.add_orchestrator(
            ORCH,
            "",
            &[TARGET],
            Some(Box::new(move |ctx, _| {
                let mut scopes = Scopes::new(ctx.context)?;
                let root = scopes.root();
                let target = scopes.start_activity(&root, TARGET, &ActivityCall::default())?;
                let end = scopes.listen(&root, "end")?;
                scopes.wait(&end)?;
                ensure!(ready.load(SeqCst), "failed by test");
                scopes.wait(&target)
            })),
        )?;
        workflows.add_orchestrator(
            CONTROL,
            "",
            &[CONTROL],
            Some(Box::new(|ctx, _| {
                ctx.context
                    .call_activity(CONTROL, &ActivityCall::default(), None)
            })),
        )?;
        serve(&workflows, automatic(), async |turns| {
            let id = start(client, ORCH, None, Value::Null).await?;
            let old = scheduled(client, turns, &id, TARGET).await?;
            client.raise_event(&id, "end", None).await?;
            let failed = client.wait(&id, WAIT).await?;
            check(&failed, &id, Status::Failed)?;
            ensure!(failed.execution_id.as_deref() == Some(old.as_str()));
            ensure!(
                failed
                    .failure_details
                    .is_some_and(|e| e.error_message.contains("failed by test"))
            );
            let failed_turn = turns.turn().await?;
            ensure!(terminal(&failed_turn)? == Some(Status::Failed));
            let mut handlers = TaskRegistry::default();
            let targets = Arc::new(AtomicUsize::new(0));
            let calls = targets.clone();
            handlers.add_activity(
                TARGET,
                "",
                Some(Box::new(move |_, _| {
                    calls.fetch_add(1, SeqCst);
                    Ok(json!("stale"))
                })),
            )?;
            handlers.add_activity(CONTROL, "", Some(Box::new(|_, _| Ok(json!(CONTROL)))))?;
            serve(&handlers, automatic(), async |activities| {
                repaired.store(true, SeqCst);
                client.rewind(&id, None).await?;
                let rewrite = turns.turn().await?;
                ensure!(
                    rewrite.instance_id == id
                        && rewrite.actions.iter().any(|a| matches!(
                            a.orchestrator_action_type,
                            Some(Action::RewindOrchestration(_))
                        ))
                );
                let wake = turns.turn().await?;
                ensure!(
                    wake.instance_id == id && wake.actions.is_empty(),
                    "unexpected rescheduling"
                );
                let row = client
                    .get(&id, false)
                    .await?
                    .context("missing rewound instance")?;
                check(&row, &id, Status::Running)?;
                let new = row.execution_id.context("missing replacement ID")?;
                ensure!(!new.is_empty() && new != old);
                let control = start(client, CONTROL, None, json!(0)).await?;
                activities.activity(CONTROL).await?;
                verify(client, &control, "", CONTROL).await?;
                observe_state(client, &id, Status::Running, Some(&new), 20, 250).await?;
                activities.empty()?;
                ensure!(targets.load(SeqCst) == 0, "canceled activity executed");
                client.terminate(&id, None, false).await?;
                check(&client.wait(&id, WAIT).await?, &id, Status::Terminated)?;
                client.purge_orchestration_state(&id, None).await?;
                Ok(())
            })
            .await
        })
        .await
    })
    .await
}

struct Handled(AtomicUsize);
impl Workflow for Handled {
    const NAME: &'static str = "RustHandledRewind";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &["RustHandled", "RustGood", "RustTerminal"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        let mut scopes = Scopes::new(ctx)?;
        let root = scopes.root();
        let task = scopes.start_activity(&root, Self::ACTIVITIES[0], &ActivityCall::default())?;
        match scopes.wait(&task) {
            Err(e) if e.is::<DurableError>() => ensure!(e.to_string().contains("handled")),
            Err(e) => return Err(e),
            Ok(_) => bail!("expected handled activity failure"),
        }
        let good = scopes.start_activity(&root, Self::ACTIVITIES[1], &ActivityCall::default())?;
        ensure!(scopes.wait(&good)? == json!("kept"));
        let last = scopes.start_activity(&root, Self::ACTIVITIES[2], &ActivityCall::default())?;
        scopes.wait(&last)
    }
    fn activity(&self, _: &str, _: i32, name: &str, _: Value) -> Result<Value> {
        self.0.fetch_add(1, SeqCst);
        match name {
            "RustGood" => Ok(json!("kept")),
            "RustHandled" => bail!("handled"),
            "RustTerminal" => bail!("terminal"),
            _ => bail!("unexpected activity"),
        }
    }
}

#[tokio::test]
async fn rejected_rewind_preserves_handled_failure_and_later_success() -> Result<()> {
    isolated(async |client| {
        let flow = Handled(AtomicUsize::new(0));
        let tracer = GoTracer::new(|_: &Span| {});
        let activities = Handled::ACTIVITIES.iter().map(|name| (*name, Handled::VERSION)).collect::<Vec<_>>();
        let registry = Registry {
            orchestrations: &[(Handled::NAME, Handled::VERSION)],
            activities: &activities,
            entities: &[],
        };
        drive(
            registry,
            Selection::Automatic,
            |request| match request {
                Request::OrchestratorRequest(req) => {
                    let pending = tracer.prepare(&flow, req, String::new(), WorkerLimits::default().completion_bytes())?;
                    Ok(Settlement::Orchestration(pending.response().clone()))
                }
                Request::ActivityRequest(req) => {
                    Ok(Settlement::Activity(ActivityHost::default().execute(req, |ctx, input| {
                        flow.activity(ctx.activity.instance_id, ctx.activity.task_id, ctx.activity.name, input)
                    })?))
                }
                _ => bail!("unexpected work kind"),
            },
            async |acks| {
                let id = start(client, Handled::NAME, Some(Handled::VERSION), Value::Null).await?;
                let failed = client.wait(&id, WAIT).await?;
                check(&failed, &id, Status::Failed)?;
                ensure!(failed.failure_details.is_some_and(|d| d.error_message.contains("terminal")));
                ensure!(flow.0.load(SeqCst) == 3);
                let original = acks.failed_turn(&id).await?;
                ensure!(original.error_message.contains("terminal"));
                client.rewind(&id, None).await?;
                let rejected = acks.failed_turn(&id).await?;
                ensure!(rejected.error_type == "UnsafeRewind" && rejected.error_message.contains("cannot safely rewind this history"));
                let history = client.history(&id, &HistoryQuery::new("", 0, 0)?).await?;
                ensure!(failed.execution_id.as_ref().is_some_and(|v| !v.is_empty()) && history.execution_id == failed.execution_id);
                ensure!(flow.0.load(SeqCst) == 3);
                let failed_count = history.events.iter().filter(|e| matches!(e.event_type, Some(Event::TaskFailed(_)))).count();
                ensure!(failed_count == 2);
                let kept = history
                    .events
                    .iter()
                    .filter(|e| matches!(&e.event_type,Some(Event::TaskCompleted(t)) if t.result.as_deref()==Some(r#""kept""#)))
                    .count();
                ensure!(kept == 1);
                client.purge_orchestration_state(&id, None).await?;
                Ok(())
            },
        )
        .await
    })
    .await
}

// The shared registry observer rejects failed activities. Record these replies
// only once the real worker reports successful settlement on the original lease.
struct Acks(mpsc::UnboundedReceiver<Settlement>);
impl Acks {
    async fn activity(&mut self) -> Result<wire::ActivityResponse> {
        while let Some(reply) = self.0.recv().await {
            if let Settlement::Activity(activity) = reply {
                return Ok(activity);
            }
        }
        bail!("worker ended before activity settlement")
    }
    async fn failed_turn(&mut self, id: &str) -> Result<wire::TaskFailureDetails> {
        while let Some(reply) = self.0.recv().await {
            if let Settlement::Orchestration(turn) = reply {
                ensure!(turn.instance_id == id);
                if terminal(&turn)? == Some(Status::Failed) {
                    for action in turn.actions {
                        if let Some(Action::CompleteOrchestration(end)) =
                            action.orchestrator_action_type
                        {
                            return end.failure_details.context("missing failure");
                        }
                    }
                }
            }
        }
        bail!("worker ended before failure settlement")
    }
}
fn dispatch(tasks: &TaskRegistry, request: Request) -> Result<Settlement> {
    let executor = tasks.executor();
    match request {
        Request::OrchestratorRequest(req) => {
            Ok(Settlement::Orchestration(executor.orchestrate(req)?))
        }
        Request::ActivityRequest(req) => Ok(Settlement::Activity(executor.activity(req)?)),
        _ => bail!("unexpected work kind"),
    }
}
async fn drive(
    registry: Registry<'_>,
    selection: Selection,
    execute: impl Fn(Request) -> Result<Settlement>,
    case: impl AsyncFnOnce(&mut Acks) -> Result<()>,
) -> Result<()> {
    let options = WorkerOptions {
        selection,
        ..automatic()
    };
    let admission = Admission::new(options, registry, None)?;
    let mut io = emulator().await?;
    let (tx, rx) = mpsc::unbounded_channel();
    let mut acks = Acks(rx);
    let pending = RefCell::new(None);
    let (owner, handle) = worker_run();
    let worker_id = Uuid::new_v4().to_string();
    let driver = admission.run(
        &mut io,
        &worker_id,
        owner,
        async |item| {
            let reply = execute(item.request.context("missing work item")?)?;
            pending.replace(Some(reply.clone()));
            Ok(reply)
        },
        |outcome| {
            if outcome == Outcome::Heartbeat {
                return true;
            }
            let Some(reply) = pending.take() else {
                return false;
            };
            outcome == Outcome::Executed && tx.send(reply).is_ok()
        },
    );
    let manage = async {
        let result = case(&mut acks).await;
        handle.stop();
        result
    };
    tokio::try_join!(driver, manage)?;
    ensure!(handle.wait().await == WorkerExit::Drained);
    Ok(())
}
