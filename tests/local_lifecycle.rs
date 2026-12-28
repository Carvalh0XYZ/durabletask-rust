// Adapted from durabletask-go/durabletasktest/host_test.go.
use anyhow::{Result, ensure};
use durabletask::{
    activity_context::{ActivityCall, ActivityLifetime},
    local_host::LocalHost,
    local_lifecycle::RunningHost,
    start_request,
    task_registry::TaskRegistry,
    wire::OrchestrationStatus,
};
use serde_json::{Value, json};
use std::{sync::Mutex, time::Duration};
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};
use tonic::Code;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn startup_rejects_cancellation_and_expiry_then_detaches() -> Result<()> {
    let mut registry = TaskRegistry::default();
    registry.add_orchestrator(
        "Complete",
        "",
        &[],
        Some(Box::new(|_, _| Ok(json!("done")))),
    )?;
    let (cancel, cancellation) = watch::channel(true);
    let mut startup = ActivityLifetime {
        cancellation,
        deadline: None,
    };
    let canceled = RunningHost::start(
        LocalHost::default(),
        TaskRegistry::default(),
        Some(&startup),
    )
    .await;
    assert!(matches!(canceled, Err(e) if e.code() == Code::Cancelled));
    cancel.send_replace(false);
    startup.deadline = Some(std::time::Instant::now() - Duration::from_secs(1));
    let expired = RunningHost::start(
        LocalHost::default(),
        TaskRegistry::default(),
        Some(&startup),
    )
    .await;
    assert!(matches!(expired, Err(e) if e.code() == Code::DeadlineExceeded));

    startup.deadline = None;
    let mut host = RunningHost::start(LocalHost::default(), registry, Some(&startup)).await?;
    cancel.send_replace(true);
    host.schedule(start_request("ready", "Complete", None, None)?)
        .await?;
    let state = tokio::time::timeout_at(deadline(), host.wait_for_completion("ready")).await??;
    assert_eq!(state.orchestration_status(), OrchestrationStatus::Completed);
    assert_eq!(
        serde_json::from_str::<Value>(state.output.as_deref().unwrap())?,
        json!("done")
    );
    host.close(deadline()).await?;
    Ok(())
}

fn waiting_workflow(registry: &mut TaskRegistry) -> Result<()> {
    registry.add_orchestrator(
        "Wait",
        "",
        &["Work"],
        Some(Box::new(|o, _| {
            o.context
                .call_activity("Work", &ActivityCall::default(), None)
        })),
    )?;
    Ok(())
}

#[tokio::test]
async fn close_deadline_cancels_the_running_activity_and_allows_join() -> Result<()> {
    let mut registry = TaskRegistry::default();
    waiting_workflow(&mut registry)?;
    let (entry, entered) = oneshot::channel();
    let (exit, exited) = oneshot::channel();
    let signals = Mutex::new(Some((entry, exit)));
    let runtime = tokio::runtime::Handle::current();
    registry.add_activity(
        "Work",
        "",
        Some(Box::new(move |ctx, _| {
            let (entry, exit) = signals.lock().unwrap().take().unwrap();
            let mut lifetime = ctx.lifetime().unwrap().clone();
            let _ = entry.send(());
            runtime.block_on(async {
                let observed = lifetime.cancellation.wait_for(|stop| *stop).await?;
                ensure!(*observed, "cancellation channel closed without a stop");
                Ok::<_, anyhow::Error>(())
            })?;
            let _ = exit.send(());
            anyhow::bail!("activity cancelled")
        })),
    )?;
    let mut host = RunningHost::start(LocalHost::default(), registry, None).await?;
    host.schedule(start_request("stuck", "Wait", None, None)?)
        .await?;
    tokio::time::timeout_at(deadline(), entered).await??;
    let error = host
        .close(Instant::now() + Duration::from_millis(50))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    tokio::time::timeout(Duration::from_secs(1), exited).await??;
    let rejected = host
        .schedule(start_request("late", "Wait", None, None)?)
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), Code::FailedPrecondition);
    host.close(deadline()).await?;
    Ok(())
}

#[tokio::test]
async fn graceful_close_finishes_admitted_activity_without_cancellation() -> Result<()> {
    let mut registry = TaskRegistry::default();
    waiting_workflow(&mut registry)?;
    let (entry, entered) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let (exit, exited) = oneshot::channel();
    let signals = Mutex::new(Some((entry, gate, exit)));
    registry.add_activity(
        "Work",
        "",
        Some(Box::new(move |ctx, _| {
            let (entry, gate, exit) = signals.lock().unwrap().take().unwrap();
            let _ = entry.send(());
            gate.recv()?;
            let _ = exit.send(*ctx.lifetime().unwrap().cancellation.borrow());
            Ok(Value::Null)
        })),
    )?;
    let mut host = RunningHost::start(LocalHost::default(), registry, None).await?;
    host.schedule(start_request("drain", "Wait", None, None)?)
        .await?;
    tokio::time::timeout_at(deadline(), entered).await??;
    tokio::select! {
        biased;
        result = host.close(deadline()) => anyhow::bail!("close returned before activity release: {result:?}"),
        () = std::future::ready(()) => release.send(())?,
    }
    host.close(deadline()).await?;
    assert!(!exited.await?);
    Ok(())
}

#[cfg(feature = "python-oracle")]
#[path = "local_lifecycle/catalog.rs"]
mod catalog;
