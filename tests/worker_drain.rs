// Drive the worker loop through individual handoffs without clocks or sleeps.
use anyhow::{Result, bail};
use durabletask::worker_drain::{WorkerExit, worker_run};
use std::{
    future::{Future, pending},
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};
use tokio::sync::oneshot::{self, error::TryRecvError};

fn once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn ready<F: Future>(future: F) -> F::Output {
    let Poll::Ready(output) = once(pin!(future)) else {
        panic!("future unexpectedly blocked")
    };
    output
}

async fn unexpected<C>(_: &mut C, _: u8) -> Result<bool> {
    panic!("delivery reached application code")
}

async fn no_abandon<C>(_: &mut C, _: u8) -> Result<()> {
    panic!("unexpected abandonment")
}

#[test]
fn shutdown_before_run_never_opens_a_listener() -> Result<()> {
    let (run, handle) = worker_run();
    handle.stop();
    ready(run.run(
        &mut (),
        async |_| -> Result<()> { panic!("started after shutdown") },
        async |_| Ok(1_u8),
        unexpected,
        no_abandon,
    ))?;
    assert_eq!(ready(handle.wait()), WorkerExit::Drained);
    Ok(())
}

struct WakeFlag(AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[test]
fn stop_wakes_blocked_open_and_idle_read_and_releases_the_listener() -> Result<()> {
    for block_open in [true, false] {
        let (run, handle) = worker_run();
        let (lease, mut closed) = oneshot::channel::<()>();
        let mut client = ();
        let mut listening = pin!(run.run(
            &mut client,
            async move |_| {
                if block_open {
                    pending::<()>().await;
                }
                Ok(lease)
            },
            async |_| pending::<Result<u8>>().await,
            unexpected,
            no_abandon,
        ));
        let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        let mut context = Context::from_waker(&waker);
        assert!(listening.as_mut().poll(&mut context).is_pending());
        assert_eq!(closed.try_recv(), Err(TryRecvError::Empty));
        flag.0.store(false, Ordering::Relaxed);
        handle.stop();
        assert!(flag.0.load(Ordering::Relaxed), "listener was never woken");
        ready(listening.as_mut())?;
        assert_eq!(closed.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(ready(handle.shutdown()), WorkerExit::Drained);
    }
    Ok(())
}

#[test]
fn stop_inside_successful_open_prevents_first_read() -> Result<()> {
    let (run, handle) = worker_run();
    ready(run.run(
        &mut (),
        async |_| {
            handle.stop();
            Ok(())
        },
        async |_| -> Result<u8> { panic!("read from stopped stream") },
        unexpected,
        no_abandon,
    ))?;
    assert_eq!(ready(handle.wait()), WorkerExit::Drained);
    Ok(())
}

#[tokio::test]
async fn duplicate_shutdown_keeps_the_lease_through_execution_and_acknowledgement() -> Result<()> {
    let (run, handle) = worker_run();
    let other = handle.clone();
    let (lease, mut closed) = oneshot::channel::<()>();
    let (finish, mut running) = oneshot::channel();
    let (ack, mut settling) = oneshot::channel();
    let mut receipts = Vec::new();
    let mut buffered = [17_u8, 23].into_iter();
    {
        let mut work = pin!(run.run(
            &mut receipts,
            async move |_| Ok(lease),
            async |_| Ok(buffered.next().expect("extra intake")),
            async |receipts, item| {
                (&mut running).await?;
                (&mut settling).await?;
                receipts.push(item);
                Ok(true)
            },
            no_abandon,
        ));
        assert!(once(work.as_mut()).is_pending());
        // Cancel one shutdown waiter after it requests stop.
        assert!(once(pin!(handle.shutdown())).is_pending());
        let mut second = pin!(other.shutdown());
        assert!(once(second.as_mut()).is_pending());
        assert_eq!(closed.try_recv(), Err(TryRecvError::Empty));
        finish.send(()).expect("execution cancelled");
        assert!(once(work.as_mut()).is_pending());
        assert!(once(second.as_mut()).is_pending());
        assert_eq!(closed.try_recv(), Err(TryRecvError::Empty));
        ack.send(()).expect("acknowledgement cancelled");
        ready(work.as_mut())?;
        assert_eq!(ready(second.as_mut()), WorkerExit::Drained);
        assert_eq!(closed.try_recv(), Err(TryRecvError::Closed));
    }
    assert_eq!(receipts, [17]);
    assert_eq!(buffered.next(), Some(23));
    let (first, late) = tokio::join!(handle.wait(), other.shutdown());
    assert_eq!((first, late), (WorkerExit::Drained, WorkerExit::Drained));
    Ok(())
}

#[test]
fn stop_during_receive_waits_for_abandonment_and_preserves_errors() {
    for fail in [false, true] {
        let (run, handle) = worker_run();
        let (lease, mut closed) = oneshot::channel::<()>();
        let (release, pending_abandon) = oneshot::channel();
        let mut abandoned = Vec::new();
        {
            let mut work = pin!(run.run(
                &mut abandoned,
                async move |_| Ok(lease),
                async |_| {
                    handle.stop();
                    Ok(41_u8)
                },
                unexpected,
                async move |items, item| {
                    pending_abandon.await?;
                    items.push(item);
                    if fail {
                        bail!("abandon unconfirmed");
                    }
                    Ok(())
                },
            ));
            assert!(once(work.as_mut()).is_pending());
            assert!(once(pin!(handle.wait())).is_pending());
            assert_eq!(closed.try_recv(), Err(TryRecvError::Empty));
            release.send(()).expect("abandonment cancelled");
            let result = ready(work.as_mut());
            if fail {
                assert_eq!(result.unwrap_err().to_string(), "abandon unconfirmed");
                assert_eq!(ready(handle.wait()), WorkerExit::Failed);
            } else {
                result.expect("abandonment failed");
                assert_eq!(ready(handle.wait()), WorkerExit::Drained);
            }
            assert_eq!(closed.try_recv(), Err(TryRecvError::Closed));
        }
        assert_eq!(abandoned, [41]);
    }
}

#[test]
fn completion_failure_during_stop_never_attempts_a_second_settlement() {
    let (run, handle) = worker_run();
    let error = ready(run.run(
        &mut (),
        async |_| Ok(()),
        async |_| Ok(1_u8),
        async |_, _| {
            handle.stop();
            bail!("acknowledgement lost")
        },
        no_abandon,
    ))
    .unwrap_err();
    assert_eq!(error.to_string(), "acknowledgement lost");
    assert_eq!(ready(handle.shutdown()), WorkerExit::Failed);
}

#[test]
fn listener_errors_survive_stop_without_a_dispatch() {
    for fail_open in [false, true] {
        let (run, handle) = worker_run();
        let error = ready(run.run(
            &mut (),
            async |_| {
                if fail_open {
                    bail!("open failed");
                }
                Ok(())
            },
            async |_| {
                handle.stop();
                bail!("read failed")
            },
            unexpected,
            no_abandon,
        ))
        .unwrap_err();
        let expected = if fail_open {
            "open failed"
        } else {
            "read failed"
        };
        assert_eq!(error.to_string(), expected);
        assert_eq!(ready(handle.wait()), WorkerExit::Failed);
    }
}

#[test]
fn owner_cancellation_is_visible_before_start_and_during_drain() {
    let (unstarted, observer) = worker_run();
    drop(unstarted);
    assert_eq!(ready(observer.wait()), WorkerExit::Cancelled);

    let (run, handle) = worker_run();
    let (lease, mut closed) = oneshot::channel::<()>();
    let mut client = ();
    let mut waiter = pin!(handle.wait());
    assert!(once(waiter.as_mut()).is_pending());
    {
        let mut work = pin!(run.run(
            &mut client,
            async move |_| Ok(lease),
            async |_| Ok(9_u8),
            async |_, _| pending::<Result<bool>>().await,
            no_abandon,
        ));
        assert!(once(work.as_mut()).is_pending());
        handle.stop();
        assert!(once(work.as_mut()).is_pending());
    }
    assert_eq!(ready(waiter.as_mut()), WorkerExit::Cancelled);
    assert_eq!(ready(handle.shutdown()), WorkerExit::Cancelled);
    assert_eq!(closed.try_recv(), Err(TryRecvError::Closed));
}

#[test]
fn fresh_run_accepts_work_after_prior_stop_and_needs_no_external_handle() -> Result<()> {
    let (prior, old_handle) = worker_run();
    old_handle.stop();
    drop(prior);
    let (run, handle) = worker_run();
    drop(handle);
    let mut deliveries = Vec::new();
    let mut single = Some(8_u8);
    let task = run.run(
        &mut deliveries,
        async |_| Ok(()),
        async move |_| Ok(single.take().expect("read after final settlement")),
        async |items, item| {
            items.push(item);
            Ok(false)
        },
        no_abandon,
    );
    fn require_send<T: Send>(_: &T) {}
    require_send(&task);
    ready(task)?;
    assert_eq!(deliveries, [8]);
    assert_eq!(ready(old_handle.wait()), WorkerExit::Cancelled);
    Ok(())
}
