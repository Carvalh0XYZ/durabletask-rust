//! CI-only contracts from Microsoft durabletask-go/tests/durabletaskscheduler.
//! Requires exclusive use of a disposable Microsoft DTS emulator on loopback (DTS_EMULATOR_PORT defaults to 8080).
#[path = "scheduler_emulator/export.rs"]
mod export;
#[path = "scheduler_emulator/history.rs"]
mod history;
#[path = "scheduler_emulator/locks.rs"]
mod locks;
#[path = "scheduler_emulator/payload_failure.rs"]
mod payload_failure;
#[path = "scheduler_emulator/trace_service.rs"]
mod trace_service;
#[path = "scheduler_emulator/worker_faults.rs"]
mod worker_faults;
use anyhow::{Context as _, Result, bail, ensure};
use durabletask::{
    Client, ClientError, Context, HistoryError, HistoryQuery, InstanceIdQuery, OrchestrationQuery,
    Progress, PurgeFilter, Retry, Workflow,
    payload::PayloadCodec,
    reuse_policy,
    rollover::ContinueAsNew,
    start_request,
    wire::{
        self, OrchestrationState, OrchestrationStatus as Status, history_event::EventType as Event,
    },
    worker_drain::{WorkerExit, worker_run},
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Mutex, mpsc},
    time::timeout,
};
use uuid::Uuid;

// dts_emulator_test.go, TestDTSEmulatorAdvancedManagementOperations.
#[tokio::test]
async fn tagged_query_continuation() -> Result<()> {
    run(async |s| {
        let ids = s.seed(3).await?;
        let mut query = OrchestrationQuery {
            instance_id_prefix: Some(s.prefix.clone()),
            tags: [("group".into(), "0".into())].into(),
            page_size: 1,
            ..Default::default()
        };
        let mut found = HashSet::new();
        for index in 0..2 {
            let page = s.client.query_instances(&query).await?;
            ensure!(page.orchestration_state.len() == 1, "missing tagged row");
            let row = &page.orchestration_state[0];
            ensure!(found.insert(row.instance_id.clone()), "duplicate result");
            if index == 0 {
                query.continuation_token =
                    Some(page.continuation_token.context("missing second page")?);
            }
        }
        ensure!(
            found == HashSet::from([ids[0].clone(), ids[2].clone()]),
            "wrong tagged set"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn list_terminal_ids() -> Result<()> {
    run(async |s| {
        let ids = s.seed(3).await?;
        let mut list = InstanceIdQuery {
            runtime_status: vec![Status::Completed],
            page_size: 100,
            ..Default::default()
        };
        let mut listed = HashSet::new();
        let mut cursors = HashSet::new();
        for _ in 0..100 {
            let page = s.client.list_instance_ids(&list).await?;
            listed.extend(page.instance_ids);
            let Some(key) = page.last_instance_key else {
                break;
            };
            ensure!(cursors.insert(key.clone()), "list cursor cycle");
            list.continuation_token = Some(key);
        }
        ensure!(
            ids.iter().all(|id| listed.contains(id)),
            "missing completed IDs"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn restart_preserves_input_and_tags() -> Result<()> {
    run(async |s| {
        let ids = s.seed(3).await?;
        let new = s.client.restart(&ids[0], true).await?;
        ensure!(
            !new.is_empty() && !ids.contains(&new),
            "restart did not allocate a new ID"
        );
        s.owned.push(new.clone());
        let state = s.finished(&new, Status::Completed).await?;
        ensure!(
            state.decode_output::<String>()?.as_deref() == Some("value-0"),
            "lost output"
        );
        ensure!(
            state.tags.get("group").is_some_and(|v| v == "0"),
            "lost tags"
        );
        s.purge(&new).await
    })
    .await
}

#[tokio::test]
async fn terminate_timer_and_batch_purge() -> Result<()> {
    run(async |s| {
        let mut ids = s.seed(3).await?;
        let wait = s.start("timer", json!({"timer":3600})).await?;
        s.client.wait_started(&wait, WAIT).await?;
        s.client.terminate(&wait, None, false).await?;
        s.finished(&wait, Status::Terminated).await?;
        let failed = s.start("failed", json!({"fail":true})).await?;
        s.finished(&failed, Status::Failed).await?;
        ids.extend([wait, failed]);
        let deleted = s
            .client
            .purge_scheduler_batch(&ids, false, Duration::from_millis(10))
            .await?;
        ensure!(deleted == 5, "wrong deletion count {deleted}");
        for id in ids {
            s.absent(&id).await?;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn filtered_purge_only_owned_completed_window() -> Result<()> {
    run(async |s| {
        let start = prost_types::Timestamp::from(SystemTime::now());
        let id = s.start("filtered", json!("purge")).await?;
        s.finished(&id, Status::Completed).await?;
        let end = prost_types::Timestamp::from(SystemTime::now() + Duration::from_secs(1));
        let filter = PurgeFilter {
            created_time_from: Some(start),
            created_time_to: Some(end),
            runtime_status: vec![Status::Completed],
        };
        // This RPC has no prefix field. Refuse a window containing other rows.
        let rows = s
            .client
            .get_all_orchestration_states(&OrchestrationQuery {
                created_time_from: Some(start),
                created_time_to: Some(end),
                runtime_status: vec![Status::Completed],
                page_size: 100,
                ..Default::default()
            })
            .await?;
        ensure!(
            rows.len() == 1 && rows[0].instance_id == id,
            "purge requires an exclusive creation window"
        );
        let count = s
            .client
            .purge_scheduler_filter(filter, false, Duration::from_millis(10))
            .await?;
        ensure!(count == 1, "unexpected filter deletion count {count}");
        s.absent(&id).await
    })
    .await
}

#[tokio::test]
async fn single_purge_preserves_control() -> Result<()> {
    run(async |s| {
        let ids = s.seed(2).await?;
        s.purge(&ids[0]).await?;
        s.state(&ids[1], Status::Completed).await?;
        ensure!(
            s.client
                .purge_scheduler_batch(&ids[1..], false, Duration::from_millis(10))
                .await?
                == 1
        );
        s.absent(&ids[1]).await
    })
    .await
}

// dts_failure_and_management_test.go.
#[tokio::test]
async fn continuation_pages_equal_large_query() -> Result<()> {
    run(async |s| {
        let expected: HashSet<_> = s.seed(6).await?.into_iter().collect();
        for size in [10, 1, 2, 4] {
            let mut q = OrchestrationQuery {
                instance_id_prefix: Some(s.prefix.clone()),
                runtime_status: vec![Status::Completed],
                page_size: size,
                ..Default::default()
            };
            let mut seen = HashSet::new();
            for page_number in 1..=8 {
                let page = s.client.query_instances(&q).await?;
                ensure!(page.orchestration_state.len() <= usize::try_from(size)?);
                for row in page.orchestration_state {
                    ensure!(
                        seen.insert(row.instance_id),
                        "duplicate row at page {page_number}"
                    );
                }
                q.continuation_token = page.continuation_token;
                if q.continuation_token.is_none() {
                    break;
                }
            }
            ensure!(
                q.continuation_token.is_none() && seen == expected,
                "incomplete pagination for {size}"
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn missing_restart_is_typed() -> Result<()> {
    run(async |s| {
        let id = format!("{}-missing", s.prefix);
        category(
            s.client.restart(&id, false).await,
            ClientError::InstanceNotFound,
        )?;
        s.absent(&id).await?;
        category(
            s.client.purge_orchestration_state(&id, None).await,
            ClientError::InstanceNotFound,
        )
    })
    .await
}

#[tokio::test]
async fn completed_instance_reuse_policies() -> Result<()> {
    run(async |s| {
        let all = [
            Status::Running,
            Status::Completed,
            Status::Failed,
            Status::Canceled,
            Status::Terminated,
            Status::Pending,
            Status::Suspended,
        ];
        for (suffix, dedupe) in [
            ("replace", &[][..]),
            ("completed", &all[1..2]),
            ("all", &all[..]),
        ] {
            let id = s.start(suffix, json!("original")).await?;
            let before = s.finished(&id, Status::Completed).await?;
            let mut req = request(&id, json!("replacement"))?;
            req.orchestration_id_reuse_policy = Some(reuse_policy(
                &dedupe.iter().copied().map(i32::from).collect::<Vec<_>>(),
            )?);
            let result = s.client.schedule(req).await;
            if dedupe.is_empty() {
                ensure!(result? == id);
                let after = s.finished(&id, Status::Completed).await?;
                ensure!(
                    after.execution_id != before.execution_id
                        && after.decode_output::<String>()?.as_deref() == Some("replacement")
                );
            } else {
                category(result, ClientError::DuplicateInstance)?;
                let current = s.state(&id, Status::Completed).await?;
                ensure!(
                    current.execution_id == before.execution_id
                        && current.decode_output::<String>()?.as_deref() == Some("original")
                );
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn sequence_metadata_and_purge() -> Result<()> {
    run(async |s| {
        let id = s.start("sequence", json!({"sequence":true})).await?;
        let state = s.finished(&id, Status::Completed).await?;
        ensure!(
            state.name == Flow::NAME
                && state.created_timestamp.is_some_and(|t| t.seconds > 0)
                && state.last_updated_timestamp.is_some_and(|t| t.seconds > 0)
        );
        ensure!(
            state.decode_output::<Value>()?
                == Some(json!([
                    "Hello, Tokyo!",
                    "Hello, London!",
                    "Hello, Seattle!"
                ]))
        );
        s.purge(&id).await
    })
    .await
}

#[tokio::test]
async fn event_delivery_survives_sender_replay() -> Result<()> {
    run(async |s| {
        let receiver = s.start("receive", json!({"listen":"ping"})).await?;
        s.client.wait_started(&receiver, WAIT).await?;
        let sender = s.start("send", json!({"send":receiver})).await?;
        s.output(&sender, json!("sent")).await?;
        s.output(&receiver, json!("pong")).await
    })
    .await
}

#[tokio::test]
async fn approval_or_durable_timer() -> Result<()> {
    run(async |s| {
        let id = s.start("approval", json!({"select_ms":60000})).await?;
        s.client.wait_started(&id, WAIT).await?;
        s.progress(Progress::Timer).await?;
        s.client
            .raise_event(&id, "approval", Some(json!("approved")))
            .await?;
        s.output(&id, json!("approved")).await?;
        let timer = s.start("expire", json!({"select_ms":10})).await?;
        s.output(&timer, json!("timeout")).await
    })
    .await
}

#[tokio::test]
async fn suspended_events_resume_in_order_and_termination_keeps_output() -> Result<()> {
    run(async |s| {
        let id = s.start("events", json!({"pair":true})).await?;
        s.client.wait_started(&id, WAIT).await?;
        s.progress(Progress::Timer).await?;
        s.suspend(&id).await?;
        for n in [1, 2] {
            s.client.raise_event(&id, "value", Some(json!(n))).await?;
        }
        incomplete(&mut s.client, &id).await?;
        s.state(&id, Status::Suspended).await?;
        s.client.resume(&id, Some("test".into())).await?;
        s.output(&id, json!([1, 2])).await?;
        let stop = s.start("terminate", json!({"timer":60})).await?;
        s.client.wait_started(&stop, WAIT).await?;
        s.client
            .terminate(&stop, Some(json!("terminated")), false)
            .await?;
        let end = s.finished(&stop, Status::Terminated).await?;
        ensure!(end.decode_output::<String>()?.as_deref() == Some("terminated"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn terminate_while_suspended() -> Result<()> {
    run(async |s| {
        let id = s.start("suspend", json!({"listen":"release"})).await?;
        s.client.wait_started(&id, WAIT).await?;
        s.progress(Progress::Waiting).await?;
        s.suspend(&id).await?;
        s.client.terminate(&id, None, false).await?;
        s.finished(&id, Status::Terminated).await?;
        Ok(())
    })
    .await
}

// dts_parity_history_test.go and TestDTSEmulatorPinnedHistoryOfContinuedExecution.
#[tokio::test]
async fn current_raw_history_and_pinned_continue_as_new() -> Result<()> {
    run(async |s| {
        let id = s.start("history", json!(0)).await?;
        let first = s
            .client
            .wait_started(&id, WAIT)
            .await?
            .execution_id
            .context("missing first execution")?;
        ensure!(!first.is_empty());
        let invented = format!("bogus-{}", Uuid::new_v4());
        let raw = raw_history(&id, &invented).await?;
        ensure!(execution(&raw)? == first);
        s.client.raise_event(&id, "advance", None).await?;
        let end = s.finished(&id, Status::Completed).await?;
        ensure!(end.decode_output::<u32>()? == Some(1));
        let current = end.execution_id.context("missing new execution")?;
        ensure!(!current.is_empty() && first != current);
        let latest = raw_history(&id, "").await?;
        let replaced = raw_history(&id, &first).await?;
        ensure!(execution(&replaced)? == current && replaced.len() == latest.len());
        let old = HistoryQuery::new(&first, 0, 0)?;
        let error = s.client.history(&id, &old).await.unwrap_err();
        ensure!(error.downcast_ref::<HistoryError>() == Some(&HistoryError::ExecutionMismatch));
        let mut delivered = 0;
        let error = PayloadCodec::disabled()
            .client(&mut s.client)
            .stream_history(&id, &old, |_| {
                delivered += 1;
                Ok(())
            })
            .await
            .unwrap_err();
        ensure!(
            error.downcast_ref::<HistoryError>() == Some(&HistoryError::ExecutionMismatch)
                && delivered == 0
        );
        let snapshot = s
            .client
            .history(&id, &HistoryQuery::new(&current, 0, 0)?)
            .await?;
        ensure!(snapshot.execution_id.as_deref() == Some(current.as_str()));
        let missing = format!("{}-absent", s.prefix);
        for pin in ["", first.as_str()] {
            ensure!(raw_history(&missing, pin).await?.is_empty());
        }
        let empty = s
            .client
            .history(&missing, &HistoryQuery::new("", 0, 0)?)
            .await?;
        ensure!(empty.execution_id.is_none() && empty.events.is_empty());
        Ok(())
    })
    .await
}

// dts_rewind_test.go.
#[tokio::test]
async fn rewind_rejects_nonfailed_instances_without_mutation() -> Result<()> {
    for status in [
        Status::Completed,
        Status::Running,
        Status::Suspended,
        Status::Terminated,
        Status::Pending,
    ] {
        run(async |s| {
            let missing = format!("{}-absent", s.prefix);
            category(
                s.client.rewind(&missing, None).await,
                ClientError::InstanceNotFound,
            )?;
            let id = format!("{}-rewind", s.prefix);
            let mut req = request(
                &id,
                if status == Status::Completed {
                    json!("done")
                } else {
                    json!({"listen":"release"})
                },
            )?;
            if status == Status::Pending {
                req.scheduled_start_timestamp =
                    Some((SystemTime::now() + Duration::from_secs(3600)).into());
            }
            s.submit(req).await?;
            if status != Status::Pending {
                s.client.wait_started(&id, WAIT).await?;
            }
            match status {
                Status::Completed => {
                    s.finished(&id, status).await?;
                }
                Status::Suspended => {
                    s.progress(Progress::Waiting).await?;
                    s.suspend(&id).await?;
                }
                Status::Terminated => {
                    s.client.terminate(&id, None, false).await?;
                    s.finished(&id, status).await?;
                }
                _ => (),
            }
            let before = s.state(&id, status).await?;
            category(s.client.rewind(&id, None).await, ClientError::InvalidState)?;
            let after = s.state(&id, status).await?;
            ensure!(before.execution_id == after.execution_id);
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn rewind_replays_success_and_reruns_failed_activity() -> Result<()> {
    run(async |s| {
        let id = s.start("repair", json!({"repair":"payload"})).await?;
        let failed = s.finished(&id, Status::Failed).await?;
        ensure!(
            failed
                .failure_details
                .context("missing activity failure")?
                .error_message
                .contains("rewind dependency unavailable")
        );
        s.progress(Progress::Completed).await?;
        ensure!(s.stats.good.load(SeqCst) == 1 && s.stats.flaky.load(SeqCst) == 1);
        let q = HistoryQuery::new("", 0, 0)?;
        let before = s.client.history(&id, &q).await?;
        ensure!(before.execution_id.as_ref().is_some_and(|e| !e.is_empty()));
        s.stats.repaired.store(true, SeqCst);
        s.client
            .rewind(&id, Some("dependency repaired".into()))
            .await?;
        s.progress(Progress::Completed).await?;
        let completed = s.finished(&id, Status::Completed).await?;
        ensure!(completed.decode_output::<String>()?.as_deref() == Some("kept:recovered:payload"));
        ensure!(s.stats.good.load(SeqCst) == 1 && s.stats.flaky.load(SeqCst) == 2);
        let after = s.client.history(&id, &q).await?;
        ensure!(
            after.execution_id != before.execution_id
                && after.execution_id == completed.execution_id
        );
        let mut kept = 0;
        for record in after.events {
            match record.event_type {
                Some(Event::TaskFailed(_) | Event::SubOrchestrationInstanceFailed(_)) => {
                    bail!("failed record retained")
                }
                Some(Event::TaskCompleted(task)) if task.result.as_deref() == Some("\"kept\"") => {
                    kept += 1
                }
                _ => (),
            }
        }
        ensure!(kept == 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn drained_worker_leaves_queued_work_for_restart() -> Result<()> {
    let _exclusive = isolate().await;
    timeout(BUDGET, async {
        let mut client = emulator().await?;
        // A completed warm-up proves the original stream opened before shutdown.
        let warm = format!("rust-warm-{}", Uuid::new_v4());
        client.schedule(request(&warm, json!("ready"))?).await?;
        let mut worker = emulator().await?;
        let (owner, handle) = worker_run();
        worker
            .work_with_control(
                &Uuid::new_v4().to_string(),
                &Flow::default(),
                Default::default(),
                None,
                owner,
                |p| p != Progress::Completed,
            )
            .await?;
        ensure!(handle.wait().await == WorkerExit::Drained);
        ensure!(
            client
                .wait(&warm, WAIT)
                .await?
                .decode_output::<String>()?
                .as_deref()
                == Some("ready")
        );
        client.purge_orchestration_state(&warm, None).await?;
        drop(worker);
        let id = format!("rust-restart-{}", Uuid::new_v4());
        client
            .schedule(request(&id, json!({"restart":true}))?)
            .await?;
        incomplete(&mut client, &id).await?;
        let mut fresh = emulator().await?;
        fresh
            .work(&Uuid::new_v4().to_string(), &Flow::default(), |p| {
                p != Progress::Completed
            })
            .await?;
        let state = client.wait(&id, WAIT).await?;
        ensure!(
            state.orchestration_status == i32::from(Status::Completed)
                && state.decode_output::<String>()?.as_deref() == Some("restarted")
        );
        client.purge_orchestration_state(&id, None).await?;
        ensure!(client.get(&id, false).await?.is_none());
        Ok(())
    })
    .await?
}

// The code of one version changes while an instance waits. No original Go or Python case.
#[tokio::test]
async fn changed_code_fails_the_waiting_instance_and_serves_the_next() -> Result<()> {
    struct Release(&'static str);
    impl Workflow for Release {
        const NAME: &'static str = "changed-code";
        const VERSION: &'static str = "1.0";
        const ACTIVITIES: &'static [&'static str] = &["before", "after"];
        fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
            let once = Retry {
                attempts: 1,
                delay: Duration::ZERO,
            };
            assert!(input != "workflow panic", "made-up fault");
            let done = ctx.activity(self.0, input.clone(), once)?;
            if input == "wait" {
                ctx.wait_event("release")?;
            }
            Ok(done)
        }
        fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
            assert!(input != "activity panic", "made-up fault");
            if input == "refused" {
                let cause = anyhow::anyhow!("invalid account").context("refused");
                return Err(durabletask::failure_properties::PermanentError::new(cause).into());
            }
            Ok(json!(name))
        }
    }
    let _exclusive = isolate().await;
    timeout(BUDGET, async {
        let mut client = emulator().await?;
        let mut create = async |input: &str| -> Result<String> {
            let id = format!("rust-changed-{}", Uuid::new_v4());
            client
                .schedule(start_request(
                    &id,
                    Release::NAME,
                    Some(Release::VERSION),
                    Some(json!(input)),
                )?)
                .await?;
            Ok(id)
        };
        let waiting = create("wait").await?;
        emulator()
            .await?
            .work(&Uuid::new_v4().to_string(), &Release("before"), |p| {
                p != Progress::Waiting
            })
            .await?;
        // A parent must see the permanent marker and the original cause after replay.
        let refused = create("refused").await?;
        let panics = [
            create("workflow panic").await?,
            create("activity panic").await?,
        ];
        let next = create("next").await?;
        client
            .raise_event(&waiting, "release", Some(json!(1)))
            .await?;
        let mut ended = 0;
        emulator()
            .await?
            .work(&Uuid::new_v4().to_string(), &Release("after"), |p| {
                ended += usize::from(p == Progress::Completed);
                ended < 5
            })
            .await?;
        let failed = client.wait(&waiting, WAIT).await?;
        ensure!(failed.orchestration_status == i32::from(Status::Failed));
        ensure!(failed.failure_details.is_some());
        let failure = client
            .wait(&refused, WAIT)
            .await?
            .failure_details
            .context("missing refusal")?;
        ensure!(failure.is_non_retriable);
        let activity = failure.inner_failure.context("missing activity failure")?;
        ensure!(
            activity
                .inner_failure
                .context("missing cause")?
                .error_message
                == "invalid account"
        );
        client.purge_orchestration_state(&refused, None).await?;
        for id in &panics {
            let state = client.wait(id, WAIT).await?;
            ensure!(state.orchestration_status == i32::from(Status::Failed));
        }
        let state = client.wait(&next, WAIT).await?;
        ensure!(state.orchestration_status == i32::from(Status::Completed));
        ensure!(state.decode_output::<String>()?.as_deref() == Some("after"));
        for id in [&waiting, &next].into_iter().chain(&panics) {
            client.purge_orchestration_state(id, None).await?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn activity_tags_and_completion_scope() -> Result<()> {
    run(async |s| {
        let id = format!("{}-tags", s.prefix);
        let mut req = request(&id, json!({"tags":true}))?;
        let parent = std::collections::HashMap::from([
            ("scope".to_owned(), "orchestration".to_owned()),
            ("parent".into(), "true".into()),
        ]);
        req.add_tags(&parent)?;
        s.submit(req).await?;
        let done = s.finished(&id, Status::Completed).await?;
        ensure!(durabletask::user_tags(&done.tags) == parent);
        let pin = done.execution_id.context("missing execution")?;
        ensure!(!pin.is_empty());
        let history = s
            .client
            .history(&id, &HistoryQuery::new(&pin, 0, 0)?)
            .await?;
        let scheduled = history
            .events
            .into_iter()
            .find_map(|record| match record.event_type {
                Some(Event::TaskScheduled(task)) => Some(task),
                _ => None,
            })
            .context("missing activity")?;
        for (key, value) in [
            ("scope", "activity"),
            ("parent", "true"),
            ("activity", "true"),
        ] {
            ensure!(
                scheduled.tags.get(key).is_some_and(|v| v == value),
                "missing {key}"
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn split_long_timer_history() -> Result<()> {
    run(async |s| {
        let id = s.start("split", json!({"split":true})).await?;
        let done = s.finished(&id, Status::Completed).await?;
        let pin = done.execution_id.context("missing execution")?;
        ensure!(!pin.is_empty());
        let history = s
            .client
            .history(&id, &HistoryQuery::new(&pin, 0, 0)?)
            .await?;
        let count = history
            .events
            .iter()
            .filter(|e| matches!(e.event_type, Some(Event::TimerCreated(_))))
            .count();
        ensure!(count == 3, "expected 3 timers, got {count}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn child_retry_and_two_rollovers() -> Result<()> {
    run(async |s| {
        let id = s.start("parent", json!({"child":{"retry":true}})).await?;
        s.output(&id, json!("recovered")).await?;
        ensure!(s.stats.retries.load(SeqCst) == 2);
        let q = HistoryQuery::new("", 0, 0)?;
        let history = s.client.history(&id, &q).await?;
        let child = child_id(&history.events)?;
        s.owned.push(child.clone());
        s.output(&child, json!("recovered")).await?;
        let rollover = s.start("generations", json!({"generation":0})).await?;
        s.output(&rollover, json!(2)).await
    })
    .await
}

#[tokio::test]
async fn rewind_child_relinks_parent_and_preserves_successes() -> Result<()> {
    run(async |s| {
        let parent = s
            .start("parent", json!({"child":{"repair":"payload"}}))
            .await?;
        let failure = s.finished(&parent, Status::Failed).await?;
        ensure!(
            failure
                .failure_details
                .context("missing failure")?
                .error_message
                .contains("rewind dependency unavailable")
        );
        s.progress(Progress::Completed).await?;
        s.progress(Progress::Completed).await?;
        let q = HistoryQuery::new("", 0, 0)?;
        let original = s.client.history(&parent, &q).await?;
        let child = child_id(&original.events)?;
        s.owned.push(child.clone());
        let leaf = s.client.history(&child, &q).await?;
        ensure!(
            s.stats.good.load(SeqCst) == 1
                && s.stats.flaky.load(SeqCst) == 1
                && s.stats.parent.load(SeqCst) == 1
        );
        s.stats.repaired.store(true, SeqCst);
        s.client
            .rewind(&parent, Some("dependency repaired".into()))
            .await?;
        s.progress(Progress::Completed).await?;
        s.progress(Progress::Completed).await?;
        s.output(&parent, json!("parent:kept:recovered:payload"))
            .await?;
        ensure!(
            s.stats.good.load(SeqCst) == 1
                && s.stats.flaky.load(SeqCst) == 2
                && s.stats.parent.load(SeqCst) == 1
        );
        let new_parent = s.client.history(&parent, &q).await?;
        let new_child = s.client.history(&child, &q).await?;
        for (before, after) in [(&original, &new_parent), (&leaf, &new_child)] {
            ensure!(
                before.execution_id.as_ref().is_some_and(|e| !e.is_empty())
                    && after.execution_id.as_ref().is_some_and(|e| !e.is_empty())
                    && before.execution_id != after.execution_id
            );
            ensure!(!after.events.iter().any(|e| matches!(
                e.event_type,
                Some(Event::TaskFailed(_) | Event::SubOrchestrationInstanceFailed(_))
            )));
        }
        let mut kept = 0;
        let mut linked = false;
        for event in new_child.events {
            match event.event_type {
                Some(Event::TaskCompleted(task)) if task.result.as_deref() == Some("\"kept\"") => {
                    kept += 1
                }
                Some(Event::ExecutionStarted(start)) => {
                    let owner = start
                        .parent_instance
                        .and_then(|p| p.orchestration_instance)
                        .context("missing parent link")?;
                    ensure!(
                        owner.instance_id == parent
                            && owner.execution_id == new_parent.execution_id
                    );
                    linked = true;
                }
                _ => (),
            }
        }
        ensure!(kept == 1 && linked);
        Ok(())
    })
    .await
}

const WAIT: Duration = Duration::from_secs(30);
const BUDGET: Duration = Duration::from_secs(120);
static SERIAL: Mutex<()> = Mutex::const_new(());
static HUB: AtomicUsize = AtomicUsize::new(0);

// DTS never offers a name to an unfiltered worker once any worker on that hub has
// filtered it. Give each case its own hub, as the originals use unique task names.
async fn isolate() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().await;
    HUB.fetch_add(1, SeqCst);
    guard
}

fn hub() -> String {
    format!("case-{}", HUB.load(SeqCst))
}

// CI shares the emulator network. Other machines can publish a loopback port.
fn emulator_port() -> Result<u16> {
    std::env::var("DTS_EMULATOR_PORT").map_or(Ok(8080), |port| Ok(port.parse()?))
}

async fn emulator() -> Result<Client> {
    ensure!(
        std::env::var("DTS_ISOLATED_RUNNER")
            .is_ok_and(|value| value.eq_ignore_ascii_case("true") || value == "1"),
        "requires the isolated emulator CI job with DTS_ISOLATED_RUNNER forwarded"
    );
    let port = emulator_port()?;
    Client::emulator(port, &hub())
        .await
        .with_context(|| format!("Microsoft DTS emulator required on 127.0.0.1:{port}"))
}

fn category<T>(result: Result<T>, expected: ClientError) -> Result<()> {
    let Err(error) = result else {
        bail!("expected {expected}")
    };
    ensure!(
        error.downcast_ref::<ClientError>() == Some(&expected),
        "expected {expected}, received {error:#}"
    );
    Ok(())
}

async fn incomplete(client: &mut Client, id: &str) -> Result<()> {
    // Bound the actual completion RPC as in the two Go noncompletion cases.
    // A transport error cannot stand in for the caller's deadline.
    match timeout(Duration::from_millis(500), client.wait(id, WAIT)).await {
        Err(_) => Ok(()),
        Ok(Err(error)) => Err(error),
        Ok(Ok(state)) => bail!(
            "unexpected completion of {id} with status {}",
            state.orchestration_status
        ),
    }
}

// A direct read distinguishes service selection from the SDK's execution pin.
async fn raw_history(id: &str, pin: &str) -> Result<Vec<wire::HistoryEvent>> {
    use wire::task_hub_sidecar_service_client::TaskHubSidecarServiceClient;
    let mut rpc =
        TaskHubSidecarServiceClient::connect(format!("http://127.0.0.1:{}", emulator_port()?))
            .await?;
    let mut req = tonic::Request::new(HistoryQuery::new(pin, 0, 0)?.request(id)?);
    req.metadata_mut().insert("taskhub", hub().parse()?);
    req.set_timeout(WAIT);
    let mut stream = rpc.stream_instance_history(req).await?.into_inner();
    let mut history = Vec::new();
    while let Some(chunk) = stream.message().await? {
        ensure!(
            history.len() + chunk.events.len() <= 100_000,
            "unexpected history size"
        );
        history.extend(chunk.events);
    }
    Ok(history)
}
fn execution(events: &[wire::HistoryEvent]) -> Result<&str> {
    events
        .iter()
        .find_map(|e| match &e.event_type {
            Some(Event::ExecutionStarted(start)) => start
                .orchestration_instance
                .as_ref()?
                .execution_id
                .as_deref(),
            _ => None,
        })
        .context("no execution identity in raw history")
}

fn child_id(events: &[wire::HistoryEvent]) -> Result<String> {
    events
        .iter()
        .find_map(|event| match &event.event_type {
            Some(Event::SubOrchestrationInstanceCreated(child)) => Some(child.instance_id.clone()),
            _ => None,
        })
        .filter(|id| !id.is_empty())
        .context("child orchestration was never created")
}

#[derive(Default)]
struct Stats {
    retries: AtomicUsize,
    parent: AtomicUsize,
    repaired: AtomicBool,
    good: AtomicUsize,
    flaky: AtomicUsize,
}
#[derive(Default)]
struct Flow(Arc<Stats>);
const ONCE: Retry = Retry {
    attempts: 1,
    delay: Duration::ZERO,
};
impl Workflow for Flow {
    const NAME: &'static str = "RustSchedulerEmulator";
    const VERSION: &'static str = "1";
    const ACTIVITIES: &'static [&'static str] = &[
        "DtsHello",
        "DtsRestart",
        "DtsKept",
        "DtsFlaky",
        "DtsRetry",
        "DtsParent",
        "DtsTagged",
    ];
    fn run(&self, ctx: &mut Context<'_>, input: Value) -> Result<Value> {
        if input.is_string() || input == json!(1) {
            return Ok(input);
        }
        if input == json!(0) {
            ctx.wait_event("advance")?;
            ctx.continue_as_new(ContinueAsNew {
                input: Some(json!(1)),
                keep_events: false,
                new_version: None,
            })?;
            return Ok(Value::Null);
        }
        if input["tags"] == true {
            let call = durabletask::activity_context::ActivityCall::default().with_tags(
                &[
                    ("scope".into(), "activity".into()),
                    ("activity".into(), "true".into()),
                ]
                .into(),
            )?;
            return ctx.call_activity("DtsTagged", &call, None);
        }
        if input["split"] == true {
            ctx.timer_with_limit(14_000_000_000, 6_000_000_000)?;
            return Ok(Value::Null);
        }
        if let Some(gen_number) = input["generation"].as_u64() {
            if gen_number < 2 {
                ctx.continue_as_new(ContinueAsNew {
                    input: Some(json!({"generation":gen_number+1})),
                    keep_events: false,
                    new_version: None,
                })?;
                return Ok(Value::Null);
            }
            return Ok(json!(gen_number));
        }
        if let Some(child) = input.get("child") {
            use durabletask::retry_policy::{RetryOptions, RetryPolicy};
            let prefix = if child.get("repair").is_some() {
                Some(ctx.activity("DtsParent", Value::Null, ONCE)?)
            } else {
                None
            };
            let options = RetryOptions::sub_orchestration(&RetryPolicy {
                max_attempts: 1,
                initial_retry_interval_ns: 1,
                ..Default::default()
            })?;
            let result = ctx.call_with_retry(Self::NAME, Some(child.clone()), &options)?;
            return match prefix {
                Some(value) => Ok(json!(format!(
                    "{}:{}",
                    value.as_str().context("missing parent result")?,
                    result.as_str().context("missing child result")?
                ))),
                None => Ok(result),
            };
        }
        if input["retry"] == true {
            return ctx.activity(
                "DtsRetry",
                Value::Null,
                Retry {
                    attempts: 2,
                    delay: Duration::from_millis(10),
                },
            );
        }
        if input["fail"] == true {
            bail!("expected failure");
        }
        if let Some(seconds) = input["timer"].as_u64() {
            ctx.timer(Duration::from_secs(seconds))?;
            return Ok(json!("done"));
        }
        if let Some(name) = input["listen"].as_str() {
            return ctx.wait_event(name);
        }
        if let Some(target) = input["send"].as_str() {
            ctx.go_send_event(target, "ping", &"pong")?;
            ctx.timer(Duration::from_millis(10))?;
            return Ok(json!("sent"));
        }
        if let Some(ms) = input["select_ms"].as_u64() {
            return Ok(ctx
                .wait_any_event(&["approval"], Duration::from_millis(ms))?
                .map_or_else(|| json!("timeout"), |(_, v)| v));
        }
        if input["pair"] == true {
            let mut values = Vec::new();
            for _ in 0..2 {
                let (_, value) = ctx
                    .wait_any_event(&["value"], Duration::from_secs(60))?
                    .context("event timed out")?;
                values.push(value);
            }
            return Ok(Value::Array(values));
        }
        if input["sequence"] == true {
            let mut results = Vec::new();
            for city in ["Tokyo", "London", "Seattle"] {
                results.push(ctx.activity("DtsHello", json!(city), ONCE)?);
            }
            return Ok(Value::Array(results));
        }
        if input["restart"] == true {
            return ctx.activity("DtsRestart", Value::Null, ONCE);
        }
        if let Some(payload) = input.get("repair") {
            let first = ctx.activity("DtsKept", Value::Null, ONCE)?;
            let second = ctx.activity("DtsFlaky", payload.clone(), ONCE)?;
            return Ok(json!(format!(
                "{}:{}",
                first.as_str().context("missing success")?,
                second.as_str().context("missing recovery")?
            )));
        }
        bail!("unrecognized emulator workflow input")
    }
    fn activity(&self, _: &str, _: i32, name: &str, input: Value) -> Result<Value> {
        match name {
            "DtsHello" => Ok(json!(format!(
                "Hello, {}!",
                input.as_str().context("missing city")?
            ))),
            "DtsRestart" => Ok(json!("restarted")),
            "DtsTagged" => Ok(json!("done")),
            "DtsRetry" => {
                ensure!(self.0.retries.fetch_add(1, SeqCst) > 0, "retry me");
                Ok(json!("recovered"))
            }
            "DtsParent" => {
                self.0.parent.fetch_add(1, SeqCst);
                Ok(json!("parent"))
            }
            "DtsKept" => {
                self.0.good.fetch_add(1, SeqCst);
                Ok(json!("kept"))
            }
            "DtsFlaky" => {
                self.0.flaky.fetch_add(1, SeqCst);
                ensure!(
                    self.0.repaired.load(SeqCst),
                    "rewind dependency unavailable"
                );
                Ok(json!(format!(
                    "recovered:{}",
                    input.as_str().context("missing payload")?
                )))
            }
            _ => bail!("unregistered activity"),
        }
    }
}

fn request(id: &str, input: Value) -> Result<wire::CreateInstanceRequest> {
    start_request(id, Flow::NAME, Some(Flow::VERSION), Some(input))
}
struct Session {
    prefix: String,
    owned: Vec<String>,
    client: Client,
    acknowledgements: mpsc::UnboundedReceiver<Progress>,
    stats: Arc<Stats>,
}
impl Session {
    async fn submit(&mut self, req: wire::CreateInstanceRequest) -> Result<String> {
        let id = req.instance_id.clone();
        ensure!(
            self.client.schedule(req).await? == id,
            "unexpected instance ID"
        );
        self.owned.push(id.clone());
        Ok(id)
    }
    async fn start(&mut self, suffix: &str, input: Value) -> Result<String> {
        self.submit(request(&format!("{}-{suffix}", self.prefix), input)?)
            .await
    }
    async fn seed(&mut self, n: usize) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        for index in 0..n {
            let mut body = request(
                &format!("{}-{index}", self.prefix),
                json!(format!("value-{index}")),
            )?;
            body.tags.insert("group".into(), (index % 2).to_string());
            let id = self.submit(body).await?;
            self.output(&id, json!(format!("value-{index}"))).await?;
            ids.push(id);
        }
        Ok(ids)
    }
    async fn finished(&mut self, id: &str, status: Status) -> Result<OrchestrationState> {
        let row = self.client.wait(id, WAIT).await?;
        check(&row, id, status)?;
        Ok(row)
    }
    async fn output(&mut self, id: &str, expected: Value) -> Result<()> {
        let row = self.finished(id, Status::Completed).await?;
        ensure!(
            row.decode_output::<Value>()? == Some(expected),
            "wrong output for {id}"
        );
        Ok(())
    }
    async fn state(&mut self, id: &str, status: Status) -> Result<OrchestrationState> {
        let row = self
            .client
            .get(id, true)
            .await?
            .context("instance missing")?;
        check(&row, id, status)?;
        Ok(row)
    }
    async fn absent(&mut self, id: &str) -> Result<()> {
        ensure!(
            self.client.get(id, true).await?.is_none(),
            "instance {id} remains"
        );
        Ok(())
    }
    async fn purge(&mut self, id: &str) -> Result<()> {
        self.client.purge_orchestration_state(id, None).await?;
        self.absent(id).await
    }
    async fn progress(&mut self, expected: Progress) -> Result<()> {
        while let Some(actual) = self.acknowledgements.recv().await {
            if actual == expected {
                return Ok(());
            }
        }
        bail!("worker ended before {expected:?}")
    }
    async fn suspend(&mut self, id: &str) -> Result<()> {
        self.client.suspend(id, Some("hold".into())).await?;
        self.progress(Progress::Waiting).await?;
        self.state(id, Status::Suspended).await?;
        Ok(())
    }
    async fn cleanup(&mut self) -> Result<()> {
        while let Some(id) = self.owned.pop() {
            let Some(row) = self.client.get(&id, false).await? else {
                continue;
            };
            if !Status::try_from(row.orchestration_status)?.is_complete() {
                self.client.terminate(&id, None, false).await?;
                self.client.wait(&id, WAIT).await?;
            }
            self.purge(&id).await?;
        }
        Ok(())
    }
}
fn check(row: &OrchestrationState, id: &str, status: Status) -> Result<()> {
    ensure!(
        row.instance_id == id && row.orchestration_status == i32::from(status),
        "expected {id} {status:?}, received {} {}",
        row.instance_id,
        row.orchestration_status
    );
    Ok(())
}

async fn run(case: impl AsyncFnOnce(&mut Session) -> Result<()>) -> Result<()> {
    let _exclusive = isolate().await;
    let (tx, rx) = mpsc::unbounded_channel();
    let flow = Flow::default();
    let mut s = Session {
        prefix: format!("rust-ci-{}", Uuid::new_v4()),
        owned: Vec::new(),
        client: timeout(WAIT, emulator()).await??,
        acknowledgements: rx,
        stats: flow.0.clone(),
    };
    let mut worker = timeout(WAIT, emulator()).await??;
    let (owner, handle) = worker_run();
    let worker_id = Uuid::new_v4().to_string();
    let drive = worker.work_with_control(&worker_id, &flow, Default::default(), None, owner, |p| {
        tx.send(p).is_ok()
    });
    let manage = async {
        let outcome = timeout(BUDGET, case(&mut s)).await;
        let cleanup = timeout(WAIT, s.cleanup()).await;
        handle.stop();
        Ok::<_, anyhow::Error>((outcome, cleanup))
    };
    let ((), (outcome, cleanup)) = timeout(BUDGET + WAIT + WAIT, async {
        tokio::try_join!(drive, manage)
    })
    .await??;
    ensure!(handle.wait().await == WorkerExit::Drained);
    cleanup.context("cleanup exceeded its deadline")??;
    outcome.context("scenario exceeded its deadline")?
}

// Microsoft durabletask-go/tests/durabletaskscheduler routing and delivery contracts.
mod registry {
    mod batch {
        include!("scheduler_emulator/batch.rs");
    }
    mod recovery {
        include!("scheduler_emulator/recovery.rs");
    }
    use super::{
        Arc, AtomicBool, AtomicUsize, BUDGET, Client, ContinueAsNew, Duration, Event, HistoryQuery,
        Result, SeqCst, Status, Uuid, Value, WAIT, WorkerExit, bail, check, emulator, ensure,
        execution, hub, isolate, json, mpsc, start_request, timeout, wire, worker_run,
    };
    use anyhow::Context as _;
    use durabletask::{
        EntityId, VersionMatch,
        activity_context::ActivityCall,
        resilience::WorkerPolicy,
        streamed_history::WorkerLimits,
        task_cancel::Scopes,
        task_registry::{ChildOptions, TaskRegistry},
        wire::{orchestrator_action::OrchestratorActionType as Action, work_item::Request},
        worker_filters::{Settlement, WorkerIntake, WorkerIo},
        worker_options::{Filters, Selection, VersionPolicy, WorkerOptions},
    };
    const ORCH: &str = "RustRegistryRoute";
    const ACT: &str = "RustRegistryActivity";
    const ENTITY: &str = "rustregistryentity";

    #[tokio::test]
    async fn strict_workers_share_name_without_crossing_versions() -> Result<()> {
        isolated(async |client| {
            let (mut one, mut two) = (TaskRegistry::default(), TaskRegistry::default());
            constant(&mut one, ORCH, "1.0", "worker-v1")?;
            constant(&mut two, ORCH, "2.0", "worker-v2")?;
            serve(&one, strict("1.0"), async |_| {
                serve(&two, strict("2.0"), async |_| {
                    for (version, want) in [("1.0", "worker-v1"), ("2.0", "worker-v2")] {
                        let id = start(client, ORCH, Some(version), Value::Null).await?;
                        verify(client, &id, version, want).await?;
                    }
                    Ok(())
                })
                .await
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn strict_mixed_registrations_route_both_task_kinds() -> Result<()> {
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            for version in ["", "1.0"] {
                tasks.add_activity(
                    ACT,
                    version,
                    Some(Box::new(move |ctx, _| {
                        ensure!(ctx.activity.version == version);
                        Ok(json!(format!("activity:{version}")))
                    })),
                )?;
                tasks.add_orchestrator(
                    ORCH,
                    version,
                    &[ACT],
                    Some(Box::new(move |ctx, _| {
                        ensure!(ctx.identity().version == version);
                        let result =
                            ctx.context
                                .call_activity(ACT, &ActivityCall::default(), None)?;
                        Ok(json!(format!(
                            "orchestration:{version}/{}",
                            result.as_str().context("missing activity result")?
                        )))
                    })),
                )?;
            }
            let mut opts = strict("1.0");
            opts.policy.allow_orchestrations(&[ORCH])?;
            opts.policy.allow_activities(&[ACT])?;
            serve(&tasks, opts, async |_| {
                for version in ["", "1.0"] {
                    let id = start(client, ORCH, Some(version), Value::Null).await?;
                    verify(
                        client,
                        &id,
                        version,
                        &format!("orchestration:{version}/activity:{version}"),
                    )
                    .await?;
                }
                Ok(())
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn older_worker_accepts_legacy_and_leaves_newer_work() -> Result<()> {
        isolated(async |client| {
            const LEGACY: &str = "RustLegacyRoute";
            let mut older = TaskRegistry::default();
            for version in ["", "1.0", "2.0", "10.0"] {
                constant(&mut older, ORCH, version, &format!("old:{version}"))?;
            }
            constant(&mut older, LEGACY, "", "legacy")?;
            let mut newer = TaskRegistry::default();
            for name in [ORCH, LEGACY] {
                constant(&mut newer, name, "10.0", "new:10.0")?;
            }
            let opts = WorkerOptions {
                policy: VersionPolicy::new(VersionMatch::CurrentOrOlder, "2.0", "1.0"),
                ..automatic()
            };
            serve(&older, opts, async |old| {
                for name in [ORCH, LEGACY] {
                    for version in ["", "1.0", "2.0"] {
                        let expected = if name == ORCH {
                            format!("old:{version}")
                        } else {
                            "legacy".into()
                        };
                        let id = start(client, name, Some(version), Value::Null).await?;
                        verify(client, &id, version, &expected).await?;
                        old.turn().await?;
                    }
                }
                let id = Uuid::new_v4().to_string();
                client
                    .with_default_version("1.0")
                    .schedule(start_request(&id, LEGACY, None, None)?)
                    .await?;
                verify(client, &id, "1.0", "legacy").await?;
                old.turn().await?;
                let mut pending = Vec::new();
                for name in [ORCH, LEGACY] {
                    pending.push(start(client, name, Some("10.0"), Value::Null).await?);
                }
                old.quiet(Duration::from_millis(500)).await?;
                serve(&newer, strict("10.0"), async |_| {
                    for id in &pending {
                        verify(client, id, "10.0", "new:10.0").await?;
                    }
                    Ok(())
                })
                .await?;
                old.empty()
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn wildcard_orchestrator_calls_named_activity() -> Result<()> {
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            register_call(&mut tasks, "*")?;
            serve(&tasks, automatic(), async |_| {
                let id = start(client, ORCH, None, Value::Null).await?;
                verify(client, &id, "", "done").await
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn unrestricted_kind_offers_then_abandons_foreign_work() -> Result<()> {
        isolated(async |client| {
            const OTHER: &str = "RustOtherRoute";
            let mut mixed = TaskRegistry::default();
            constant(&mut mixed, ORCH, "", "mine")?;
            mixed.add_activity("*", "", Some(Box::new(|_, _| Ok(Value::Null))))?;
            let mut owner = TaskRegistry::default();
            constant(&mut owner, OTHER, "", "other")?;
            let options = explicit(Filters {
                named: wire::WorkItemFilters {
                    orchestrations: vec![wire::OrchestrationFilter::new(ORCH, &[])],
                    ..Default::default()
                },
                ..Default::default()
            });
            serve(&mixed, options, async |events| {
                let id = start(client, OTHER, None, Value::Null).await?;
                let Notice::Released(actual) = events.next().await? else {
                    bail!("foreign work was executed")
                };
                ensure!(actual == id, "wrong orchestration abandoned");
                serve(&owner, automatic(), async |_| {
                    verify(client, &id, "", "other").await
                })
                .await
            })
            .await
        })
        .await
    }

    // A control queued later proves each raw stream was serving. A subsequent
    // registered worker must execute the withheld work before the test exits.
    #[tokio::test]
    async fn omitted_filter_lists_on_real_streams() -> Result<()> {
        for omitted in [Kind::Turn, Kind::Activity, Kind::Entity, Kind::All] {
            isolated(async |client| {
                let entity = EntityId::new(ENTITY, &Uuid::new_v4().to_string())?;
                let mut tasks = TaskRegistry::default();
                register_call(&mut tasks, ORCH)?;
                let calls = Arc::new(AtomicUsize::new(0));
                let signals = calls.clone();
                let wanted = entity.clone();
                tasks.add_entity(
                    ENTITY,
                    Some(Box::new(move |ctx| {
                        ensure!(ctx.id() == &wanted && ctx.operation() == "op");
                        signals.fetch_add(1, SeqCst);
                        ctx.delete_state();
                        Ok(None)
                    })),
                )?;
                let mut stream = Raw::open(omitted).await?;
                if omitted == Kind::Entity {
                    signal(client, &entity).await?;
                }
                let id = start(client, ORCH, None, Value::Null).await?;
                if omitted == Kind::Activity {
                    stream.advance(&id, Some(ACT), 0).await?;
                }
                if omitted != Kind::Entity {
                    signal(client, &entity).await?;
                    stream.release(Kind::Entity, &entity.to_string()).await?;
                }
                match omitted {
                    Kind::Turn => stream.withheld(Kind::Turn).await?,
                    Kind::Entity => {
                        stream.advance(&id, None, 0).await?;
                        stream.withheld(Kind::Entity).await?;
                    }
                    Kind::Activity => {
                        stream.withheld(Kind::Activity).await?;
                        let activity_only = explicit(Filters {
                            named: wire::WorkItemFilters {
                                activities: vec![wire::ActivityFilter::new(ACT, &[])],
                                entities: vec![wire::EntityFilter::new(ENTITY)?],
                                ..Default::default()
                            },
                            reject_orchestrations: true,
                            ..Default::default()
                        });
                        return serve(&tasks, activity_only, async |events| {
                            events.activity(ACT).await?;
                            stream.advance(&id, None, 1).await?;
                            completed(client, &id).await?;
                            drop(stream);
                            events.entity().await?;
                            ensure!(calls.load(SeqCst) > 0);
                            Ok(())
                        })
                        .await;
                    }
                    Kind::All => {
                        stream.advance(&id, Some(ACT), 0).await?;
                        stream.release(Kind::Activity, ACT).await?;
                    }
                }
                drop(stream);
                let worker = if omitted == Kind::Entity {
                    explicit(Filters {
                        named: wire::WorkItemFilters {
                            entities: vec![wire::EntityFilter::new(ENTITY)?],
                            ..Default::default()
                        },
                        reject_orchestrations: true,
                        reject_activities: true,
                        ..Default::default()
                    })
                } else if omitted == Kind::All {
                    WorkerOptions::default()
                } else {
                    automatic()
                };
                serve(&tasks, worker, async |events| {
                    completed(client, &id).await?;
                    events.entity().await?;
                    ensure!(calls.load(SeqCst) > 0);
                    Ok(())
                })
                .await
            })
            .await?;
        }
        Ok(())
    }

    const TARGET: &str = "RustQueued";
    const CONTROL: &str = "RustCurrent";
    const GRACE: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn terminal_transition_cancels_queued_activity() -> Result<()> {
        for expected in [Status::Completed, Status::Failed, Status::Terminated] {
            isolated(async |client| {
                let mut workflows = TaskRegistry::default();
                workflows.add_orchestrator(
                    ORCH,
                    "",
                    &[TARGET],
                    Some(Box::new(move |ctx, _| {
                        ctx.context
                            .schedule_activity(TARGET, &ActivityCall::default())?;
                        if expected == Status::Completed {
                            return Ok(json!("done"));
                        }
                        ctx.context.wait_event("end")?;
                        bail!("failed by test")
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
                    let id = start(client, ORCH, None, json!(0)).await?;
                    scheduled(client, turns, &id, TARGET).await?;
                    match expected {
                        Status::Failed => client.raise_event(&id, "end", None).await?,
                        Status::Terminated => client.terminate(&id, None, false).await?,
                        _ => {}
                    }
                    check(&client.wait(&id, WAIT).await?, &id, expected)?;
                    let control = start(client, CONTROL, None, json!(0)).await?;
                    serve(
                        &activities(&[TARGET, CONTROL])?,
                        automatic(),
                        async |calls| {
                            calls.activity(CONTROL).await?;
                            verify(client, &control, "", CONTROL).await?;
                            calls.quiet(GRACE).await
                        },
                    )
                    .await?;
                    client.purge_orchestration_state(&id, None).await?;
                    Ok(())
                })
                .await
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn restart_only_delivers_new_execution() -> Result<()> {
        isolated(async |client| {
            let mut workflows = TaskRegistry::default();
            workflows.add_orchestrator(
                ORCH,
                "",
                &[TARGET],
                Some(Box::new(|ctx, _| {
                    let mut scopes = Scopes::new(ctx.context)?;
                    let root = scopes.root();
                    let _pending =
                        scopes.start_activity(&root, TARGET, &ActivityCall::default())?;
                    let end = scopes.listen(&root, "end")?;
                    scopes.wait(&end)
                })),
            )?;
            serve(&workflows, automatic(), async |turns| {
                let id = start(client, ORCH, None, json!(0)).await?;
                let first = scheduled(client, turns, &id, TARGET).await?;
                client.raise_event(&id, "end", None).await?;
                turns.turn().await?;
                check(&client.wait(&id, WAIT).await?, &id, Status::Completed)?;
                ensure!(client.restart(&id, false).await? == id);
                let second = scheduled(client, turns, &id, TARGET).await?;
                ensure!(second != first);
                serve(
                    &activities(&[TARGET, CONTROL])?,
                    automatic(),
                    async |calls| {
                        ensure!(calls.activity(TARGET).await? == second);
                        calls.quiet(GRACE).await
                    },
                )
                .await?;
                client.raise_event(&id, "end", None).await?;
                completed(client, &id).await
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn rollover_distinguishes_prior_and_same_turn_work() -> Result<()> {
        for prior in [true, false] {
            isolated(async |client| {
                let mut workflows = TaskRegistry::default();
                workflows.add_orchestrator(
                    ORCH,
                    "",
                    &[TARGET, CONTROL],
                    Some(Box::new(move |ctx, input| {
                        if input == 0 {
                            ctx.context
                                .schedule_activity(TARGET, &ActivityCall::default())?;
                            if prior {
                                ctx.context.wait_event("next")?;
                            }
                            ctx.context.continue_as_new(ContinueAsNew {
                                input: Some(json!(1)),
                                ..Default::default()
                            })?;
                            return Ok(Value::Null);
                        }
                        let value =
                            ctx.context
                                .call_activity(CONTROL, &ActivityCall::default(), None)?;
                        if !prior {
                            ctx.context.wait_event("end")?;
                        }
                        Ok(value)
                    })),
                )?;
                serve(&workflows, automatic(), async |turns| {
                    let id = start(client, ORCH, None, json!(0)).await?;
                    let first = if prior {
                        let old = scheduled(client, turns, &id, TARGET).await?;
                        client.raise_event(&id, "next", None).await?;
                        Some(old)
                    } else {
                        None
                    };
                    let rollover = turns.turn().await?;
                    ensure!(terminal(&rollover)? == Some(Status::ContinuedAsNew));
                    let current = scheduled(client, turns, &id, CONTROL).await?;
                    ensure!(first.as_ref() != Some(&current));
                    if prior {
                        // Settle the stale activity first. DTS does not promise queue order.
                        serve(&activities(&[TARGET])?, automatic(), async |calls| {
                            ensure!(calls.activity(TARGET).await? == current);
                            Ok(())
                        })
                        .await?;
                    }
                    serve(
                        &activities(&[TARGET, CONTROL])?,
                        automatic(),
                        async |calls| {
                            ensure!(calls.activity(CONTROL).await? == current);
                            if !prior {
                                calls.quiet(GRACE).await?;
                                check(
                                    &client.get(&id, true).await?.context("missing rollover")?,
                                    &id,
                                    Status::Running,
                                )?;
                                client.raise_event(&id, "end", None).await?;
                            }
                            verify(client, &id, "", CONTROL).await
                        },
                    )
                    .await
                })
                .await
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn teardown_preserves_status_order_and_joined_cleanup() -> Result<()> {
        for mode in [
            "status",
            "completed",
            "continued",
            "terminated",
            "root-failure",
            "root-defer",
            "join",
        ] {
            isolated(async |client| {
                let mut tasks = TaskRegistry::default();
                tasks.add_activity(ACT, "", Some(Box::new(|_, _| Ok(json!("cleaned")))))?;
                tasks.add_orchestrator(
                    ORCH,
                    "",
                    &[ACT],
                    Some(Box::new(move |ctx, input| {
                        if mode == "continued" && input == 1 {
                            return Ok(json!("next-generation"));
                        }
                        ctx.context.task_scope(|scope| {
                            match mode {
                                "status" => {
                                    scope.set_status("waiting")?;
                                    scope.defer(|child| child.set_status("finished"))?;
                                }
                                "root-defer" => scope.defer(|child| {
                                    child.activity(ACT, None::<&Value>, None).map(drop)
                                })?,
                                "join" => {
                                    let work = scope.listen(
                                        "work",
                                        |_, _| bail!("work won"),
                                        |child| child.activity(ACT, None::<&Value>, None).map(drop),
                                    )?;
                                    scope.wait_event("finish")?;
                                    scope.cancel_and_join(work)?;
                                    return Ok(json!("joined"));
                                }
                                _ => {
                                    scope.listen(
                                        "signal",
                                        |_, _| Ok(()),
                                        |child| child.activity(ACT, None::<&Value>, None).map(drop),
                                    )?;
                                }
                            }
                            scope.wait_event("finish")?;
                            if mode == "root-failure" {
                                bail!("intentional root failure");
                            }
                            if mode == "continued" {
                                scope.continue_as_new(ContinueAsNew {
                                    input: Some(json!(1)),
                                    ..Default::default()
                                })?;
                            }
                            Ok(json!("done"))
                        })
                    })),
                )?;
                serve(
                    &tasks,
                    WorkerOptions {
                        retry_attempts: 1,
                        ..automatic()
                    },
                    async |events| {
                        let id = start(client, ORCH, None, json!(0)).await?;
                        let initial = events.turn().await?;
                        ensure!(
                            initial.instance_id == id && terminal(&initial)?.is_none(),
                            "premature completion in {mode}"
                        );
                        if mode == "status" {
                            ensure!(initial.custom_status.as_deref() == Some("waiting"));
                            client.raise_event(&id, "unrelated", None).await?;
                            let replay = events.turn().await?;
                            ensure!(
                                terminal(&replay)?.is_none()
                                    && replay.custom_status.as_deref() == Some("waiting")
                            );
                        }
                        if mode == "terminated" {
                            client.terminate(&id, None, false).await?;
                        } else {
                            client.raise_event(&id, "finish", None).await?;
                        }
                        let expected = match mode {
                            "terminated" => Status::Terminated,
                            "root-failure" => Status::Failed,
                            _ => Status::Completed,
                        };
                        let mut continued = false;
                        loop {
                            let reply = events.turn().await?;
                            ensure!(reply.instance_id == id);
                            match terminal(&reply)? {
                                None => {
                                    if mode == "status" {
                                        ensure!(reply.custom_status.as_deref() == Some("waiting"));
                                    }
                                }
                                Some(Status::ContinuedAsNew) => {
                                    ensure!(!continued);
                                    continued = true;
                                }
                                Some(status) => {
                                    ensure!(status == expected, "wrong terminal status in {mode}");
                                    break;
                                }
                            }
                        }
                        ensure!(continued == (mode == "continued"));
                        let row = client.wait(&id, WAIT).await?;
                        check(&row, &id, expected)?;
                        if matches!(mode, "root-defer" | "join") {
                            let pin = row.execution_id.context("missing execution")?;
                            ensure!(!pin.is_empty());
                            let history =
                                client.history(&id, &HistoryQuery::new(&pin, 0, 0)?).await?;
                            let (mut scheduled, mut done, mut ended) = (None, false, false);
                            for event in history.events {
                                match event.event_type {
                                    Some(Event::TaskScheduled(task)) => {
                                        ensure!(task.name == ACT && scheduled.is_none() && !ended);
                                        scheduled = Some(event.event_id);
                                    }
                                    Some(Event::TaskCompleted(task)) => {
                                        ensure!(
                                            Some(task.task_scheduled_id) == scheduled
                                                && !ended
                                                && !done
                                        );
                                        done = true;
                                    }
                                    Some(Event::ExecutionCompleted(_)) => {
                                        ensure!(done);
                                        ended = true;
                                    }
                                    _ => {}
                                }
                            }
                            ensure!(ended, "missing terminal cleanup history");
                        }
                        client.purge_orchestration_state(&id, None).await?;
                        Ok(())
                    },
                )
                .await
            })
            .await
            .with_context(|| format!("teardown {mode}"))?;
        }
        Ok(())
    }

    fn terminal(reply: &wire::OrchestratorResponse) -> Result<Option<Status>> {
        for (index, action) in reply.actions.iter().enumerate() {
            if let Some(Action::CompleteOrchestration(end)) = &action.orchestrator_action_type {
                ensure!(index + 1 == reply.actions.len(), "action after completion");
                return Ok(Some(Status::try_from(end.orchestration_status)?));
            }
        }
        Ok(None)
    }

    async fn scheduled(
        client: &mut Client,
        events: &mut Events,
        id: &str,
        name: &str,
    ) -> Result<String> {
        let turn = events.turn().await?;
        ensure!(turn.instance_id == id);
        let history = client.history(id, &HistoryQuery::new("", 0, 0)?).await?;
        ensure!(
            history.events.iter().any(|e| e.event_id == 0
                && matches!(&e.event_type, Some(Event::TaskScheduled(t)) if t.name == name)),
            "missing task zero {name}"
        );
        let pin = execution(&history.events)?;
        ensure!(!pin.is_empty());
        Ok(pin.to_owned())
    }

    fn activities(names: &[&'static str]) -> Result<TaskRegistry> {
        let mut tasks = TaskRegistry::default();
        for &name in names {
            tasks.add_activity(
                name,
                "",
                Some(Box::new(|ctx, _| Ok(json!(ctx.activity.name)))),
            )?;
        }
        Ok(tasks)
    }

    fn automatic() -> WorkerOptions {
        WorkerOptions {
            selection: Selection::Automatic,
            activities: 1,
            orchestrations: 1,
            entities: 1,
            ..Default::default()
        }
    }
    fn strict(version: &str) -> WorkerOptions {
        WorkerOptions {
            policy: VersionPolicy::new(VersionMatch::Strict, version, version),
            ..automatic()
        }
    }
    fn explicit(filters: Filters) -> WorkerOptions {
        WorkerOptions {
            selection: Selection::Explicit(filters),
            ..automatic()
        }
    }
    fn constant(tasks: &mut TaskRegistry, name: &str, version: &str, output: &str) -> Result<()> {
        let value = json!(output);
        tasks.add_orchestrator(
            name,
            version,
            &[],
            Some(Box::new(move |_, _| Ok(value.clone()))),
        )
    }
    fn register_call(tasks: &mut TaskRegistry, name: &str) -> Result<()> {
        tasks.add_activity(ACT, "", Some(Box::new(|_, _| Ok(json!("done")))))?;
        tasks.add_orchestrator(
            name,
            "",
            &[ACT],
            Some(Box::new(|ctx, _| {
                ctx.context
                    .call_activity(ACT, &ActivityCall::default(), None)
            })),
        )
    }
    async fn isolated(case: impl AsyncFnOnce(&mut Client) -> Result<()>) -> Result<()> {
        ensure!(
            std::env::var("DTS_ISOLATED_RUNNER").as_deref() == Ok("True"),
            "emulator tests require CI"
        );
        let _exclusive = isolate().await;
        let mut client = timeout(WAIT, emulator()).await??;
        timeout(BUDGET, case(&mut client)).await?
    }
    async fn start(
        client: &mut Client,
        name: &str,
        version: Option<&str>,
        input: Value,
    ) -> Result<String> {
        let id = Uuid::new_v4().to_string();
        client
            .schedule(start_request(&id, name, version, Some(input))?)
            .await
    }
    async fn signal(client: &mut Client, id: &EntityId) -> Result<()> {
        client
            .signal_entity(id, "op", &Uuid::new_v4().to_string(), None)
            .await
    }
    async fn completed(client: &mut Client, id: &str) -> Result<()> {
        check(&client.wait(id, WAIT).await?, id, Status::Completed)?;
        client.purge_orchestration_state(id, None).await?;
        Ok(())
    }
    async fn verify(client: &mut Client, id: &str, version: &str, output: &str) -> Result<()> {
        let row = client.wait(id, WAIT).await?;
        check(&row, id, Status::Completed)?;
        ensure!(row.version.as_deref().unwrap_or_default() == version);
        ensure!(
            row.decode_output::<String>()?.as_deref() == Some(output),
            "wrong output for {id}"
        );
        client.purge_orchestration_state(id, None).await?;
        Ok(())
    }

    // Only record public task identities and acknowledged turns. Never retain lease tokens.
    enum Notice {
        Offered(String),
        Released(String),
        Turn(Box<wire::OrchestratorResponse>),
        Activity(String, String),
        ActivityDone,
        Entity,
    }
    struct Observer {
        client: Client,
        tx: mpsc::UnboundedSender<Notice>,
    }
    impl WorkerIo for Observer {
        async fn history(
            &mut self,
            req: wire::OrchestratorRequest,
            limits: WorkerLimits,
            policy: WorkerPolicy,
        ) -> Result<wire::OrchestratorRequest> {
            WorkerIo::history(&mut self.client, req, limits, policy).await
        }
        async fn settle(&mut self, rpc: Settlement) -> Result<()> {
            let notice = match &rpc {
                Settlement::Orchestration(reply) => {
                    let mut copy = reply.clone();
                    copy.completion_token.clear();
                    Notice::Turn(Box::new(copy))
                }
                Settlement::Activity(reply) => {
                    ensure!(reply.failure_details.is_none(), "activity failed");
                    Notice::ActivityDone
                }
                Settlement::Entity(reply) => {
                    ensure!(
                        reply.failure_details.is_none()
                            && !reply.results.is_empty()
                            && reply.results.iter().all(|r| matches!(
                                r.result_type,
                                Some(wire::operation_result::ResultType::Success(_))
                            )),
                        "entity operation failed"
                    );
                    Notice::Entity
                }
                Settlement::Abandon(_) => Notice::Released(String::new()),
            };
            self.client.settle(rpc).await?;
            let _ = self.tx.send(notice);
            Ok(())
        }
    }
    impl WorkerIntake for Observer {
        type Stream = (
            <Client as WorkerIntake>::Stream,
            mpsc::UnboundedSender<Notice>,
        );
        async fn open(
            &mut self,
            id: &str,
            request: wire::GetWorkItemsRequest,
            policy: WorkerPolicy,
        ) -> Result<Self::Stream> {
            Ok((
                self.client.open(id, request, policy).await?,
                self.tx.clone(),
            ))
        }
        async fn receive(
            stream: &mut Self::Stream,
            policy: WorkerPolicy,
        ) -> Result<Option<wire::WorkItem>> {
            let item = Client::receive(&mut stream.0, policy)
                .await?
                .context("unexpected end of worker stream")?;
            match &item.request {
                Some(Request::OrchestratorRequest(req)) => {
                    let _ = stream.1.send(Notice::Offered(req.instance_id.clone()));
                }
                Some(Request::ActivityRequest(req)) => {
                    let pin = req
                        .orchestration_instance
                        .as_ref()
                        .and_then(|v| v.execution_id.clone())
                        .unwrap_or_default();
                    let _ = stream.1.send(Notice::Activity(req.name.clone(), pin));
                }
                _ => {}
            }
            Ok(Some(item))
        }
    }
    struct Events {
        rx: mpsc::UnboundedReceiver<Notice>,
        entity_seen: bool,
    }
    impl Events {
        async fn read(&mut self) -> Result<Notice> {
            timeout(WAIT, self.rx.recv())
                .await?
                .context("worker closed")
        }
        async fn next(&mut self) -> Result<Notice> {
            match self.read().await? {
                Notice::Offered(id) => match self.read().await? {
                    Notice::Released(_) => Ok(Notice::Released(id)),
                    Notice::Turn(turn) if turn.instance_id == id => Ok(Notice::Turn(turn)),
                    _ => bail!("unexpected orchestration settlement"),
                },
                other => Ok(other),
            }
        }
        async fn turn(&mut self) -> Result<Box<wire::OrchestratorResponse>> {
            loop {
                match self.next().await? {
                    Notice::Turn(turn) => return Ok(turn),
                    Notice::Activity(_, _) | Notice::ActivityDone => {}
                    _ => bail!("unexpected delivery while waiting for orchestration"),
                }
            }
        }
        async fn entity(&mut self) -> Result<()> {
            while !self.entity_seen {
                match self.next().await? {
                    Notice::Entity => self.entity_seen = true,
                    Notice::Released(_) => bail!("unexpected abandonment"),
                    _ => {}
                }
            }
            Ok(())
        }
        async fn activity(&mut self, want: &str) -> Result<String> {
            loop {
                match self.next().await? {
                    Notice::Activity(name, pin) => {
                        ensure!(name == want, "received {name} before {want}");
                        ensure!(
                            matches!(self.read().await?, Notice::ActivityDone),
                            "activity was not acknowledged"
                        );
                        return Ok(pin);
                    }
                    Notice::Entity => self.entity_seen = true,
                    _ => bail!("unexpected work before {want}"),
                }
            }
        }
        async fn quiet(&mut self, interval: Duration) -> Result<()> {
            ensure!(
                timeout(interval, self.rx.recv()).await.is_err(),
                "unexpected delivery or closed stream"
            );
            Ok(())
        }
        fn empty(&mut self) -> Result<()> {
            ensure!(
                matches!(self.rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
                "unexpected worker event"
            );
            Ok(())
        }
    }

    async fn serve(
        tasks: &TaskRegistry,
        options: WorkerOptions,
        case: impl AsyncFnOnce(&mut Events) -> Result<()>,
    ) -> Result<()> {
        configured(RegistryWorker::new(tasks), options, case).await
    }

    async fn configured(
        worker: RegistryWorker<'_>,
        options: WorkerOptions,
        case: impl AsyncFnOnce(&mut Events) -> Result<()>,
    ) -> Result<()> {
        configured_on(
            worker,
            options,
            emulator().await?,
            Uuid::new_v4().to_string(),
            case,
        )
        .await
    }

    async fn configured_on(
        worker: RegistryWorker<'_>,
        options: WorkerOptions,
        client: Client,
        id: String,
        case: impl AsyncFnOnce(&mut Events) -> Result<()>,
    ) -> Result<()> {
        let worker = worker.with_client_limits(&client)?;
        let (tx, rx) = mpsc::unbounded_channel();
        let mut observer = Observer { client, tx };
        let mut events = Events {
            rx,
            entity_seen: false,
        };
        let (run, handle) = worker_run();
        let driver = Box::pin(worker.run(&mut observer, &id, options, run, |_| true));
        let manage = async {
            let result = case(&mut events).await;
            handle.stop();
            result
        };
        tokio::try_join!(driver, manage)?;
        ensure!(handle.wait().await == WorkerExit::Drained);
        Ok(())
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Kind {
        Turn,
        Activity,
        Entity,
        All,
    }
    struct Raw {
        client: Client,
        stream: <Client as WorkerIntake>::Stream,
        pending: Vec<wire::WorkItem>,
    }
    impl Raw {
        async fn open(omitted: Kind) -> Result<Self> {
            let mut filters = wire::WorkItemFilters::default();
            if matches!(omitted, Kind::Activity | Kind::Entity) {
                filters
                    .orchestrations
                    .push(wire::OrchestrationFilter::new(ORCH, &[]));
            }
            if omitted == Kind::Entity {
                filters.activities.push(wire::ActivityFilter::new(ACT, &[]));
            }
            if matches!(omitted, Kind::Activity | Kind::Turn) {
                filters.entities.push(wire::EntityFilter::new(ENTITY)?);
            }
            let mut client = emulator().await?;
            let stream = client
                .open(
                    &Uuid::new_v4().to_string(),
                    wire::GetWorkItemsRequest {
                        max_concurrent_orchestration_work_items: 4,
                        max_concurrent_activity_work_items: 4,
                        max_concurrent_entity_work_items: 4,
                        capabilities: vec![wire::WorkerCapability::HistoryStreaming.into()],
                        work_item_filters: Some(filters),
                    },
                    WorkerPolicy::default(),
                )
                .await?;
            Ok(Self {
                client,
                stream,
                pending: Vec::new(),
            })
        }
        fn identify(item: &wire::WorkItem) -> Option<(Kind, &str)> {
            match item.request.as_ref()? {
                Request::ActivityRequest(req) => Some((Kind::Activity, &req.name)),
                Request::OrchestratorRequest(req) => Some((Kind::Turn, &req.instance_id)),
                Request::EntityRequest(req) => Some((Kind::Entity, &req.instance_id)),
                Request::EntityRequestV2(req) => Some((Kind::Entity, &req.instance_id)),
                Request::HealthPing(_) => None,
            }
        }
        async fn take(&mut self, kind: Kind) -> Result<wire::WorkItem> {
            let matches =
                |item: &wire::WorkItem| Self::identify(item).is_some_and(|(k, _)| k == kind);
            if let Some(i) = self.pending.iter().position(matches) {
                return Ok(self.pending.remove(i));
            }
            timeout(WAIT, async {
                loop {
                    let item = Client::receive(&mut self.stream, WorkerPolicy::default())
                        .await?
                        .context("raw stream closed")?;
                    if matches(&item) {
                        return Ok(item);
                    }
                    if !matches!(item.request, Some(Request::HealthPing(_))) {
                        ensure!(item.request.is_some(), "empty delivery");
                        self.pending.push(item);
                    }
                }
            })
            .await?
        }
        async fn withheld(&mut self, kind: Kind) -> Result<()> {
            match timeout(Duration::from_secs(3), self.take(kind)).await {
                Err(_) => Ok(()),
                Ok(Err(e)) => Err(e),
                Ok(Ok(_)) => bail!("received excluded {kind:?}"),
            }
        }
        async fn release(&mut self, kind: Kind, expected: &str) -> Result<()> {
            let item = self.take(kind).await?;
            ensure!(Self::identify(&item) == Some((kind, expected)));
            self.client.settle(Settlement::Abandon(item)).await
        }
        async fn advance(&mut self, id: &str, activity: Option<&str>, sequence: i32) -> Result<()> {
            let item = self.take(Kind::Turn).await?;
            ensure!(Self::identify(&item) == Some((Kind::Turn, id)));
            let action = match activity {
                Some(name) => Action::ScheduleTask(wire::ScheduleTaskAction {
                    name: name.into(),
                    ..Default::default()
                }),
                None => Action::CompleteOrchestration(wire::CompleteOrchestrationAction {
                    orchestration_status: Status::Completed.into(),
                    ..Default::default()
                }),
            };
            self.client
                .settle(Settlement::Orchestration(wire::OrchestratorResponse {
                    instance_id: id.into(),
                    completion_token: item.completion_token,
                    actions: vec![wire::OrchestratorAction {
                        id: sequence,
                        orchestrator_action_type: Some(action),
                    }],
                    ..Default::default()
                }))
                .await
        }
    }

    use durabletask::{
        channel_selection::{Choice, Selections},
        channels::Selected,
        failure_properties::DurableError,
        python_codec::{DataConverter, Decoded},
        scheduler_client::RegistryWorker,
        task_runtime::ActivityBatch,
        task_teardown::WaitGroup,
    };

    #[tokio::test]
    async fn cancellation_before_first_yield_survives_replay() -> Result<()> {
        use std::{cell::Cell, rc::Rc};
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            tasks.add_orchestrator(
                ORCH,
                "",
                &[],
                Some(Box::new(|ctx, input| {
                    let mut scopes = Scopes::new(ctx.context)?;
                    let root = scopes.root();
                    let child = scopes.child(&root)?;
                    if input == true {
                        scopes.cancel(&child)?;
                    }
                    let ran = Rc::new(Cell::new(false));
                    let mark = ran.clone();
                    scopes.enqueue(&child, move |branch| {
                        mark.set(true);
                        branch.set_status(json!("canceled callback ran"));
                        Ok(())
                    })?;
                    scopes.cancel(&child)?;
                    let join = WaitGroup::default();
                    join.add()?;
                    let sibling = join.clone();
                    scopes.enqueue(&root, move |_| sibling.done())?;
                    scopes.wait_group(&join)?;
                    let timer = scopes.timer(&root, Duration::from_millis(20))?;
                    scopes.wait(&timer)?;
                    Ok(json!(!ran.get() && join.is_done()))
                })),
            )?;
            serve(&tasks, automatic(), async |events| {
                for before in [false, true] {
                    let id = start(client, ORCH, None, json!(before)).await?;
                    let turn = events.turn().await?;
                    ensure!(turn.actions.iter().any(|a| matches!(
                        a.orchestrator_action_type,
                        Some(Action::CreateTimer(_))
                    )));
                    let replay = events.turn().await?;
                    ensure!(terminal(&replay)? == Some(Status::Completed));
                    let row = client.wait(&id, WAIT).await?;
                    check(&row, &id, Status::Completed)?;
                    ensure!(
                        row.output.as_deref() == Some("true")
                            && row.custom_status.as_deref().unwrap_or_default().is_empty()
                    );
                    client.purge_orchestration_state(&id, None).await?;
                }
                Ok(())
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn channel_yields_to_durable_branches_or_fails_deadlock() -> Result<()> {
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            tasks.add_activity(
                ACT,
                "",
                Some(Box::new(|_, v| {
                    Ok(json!(2 * v.as_i64().context("number")?))
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "",
                &[ACT],
                Some(Box::new(|ctx, input| {
                    let mut local = Selections::<i64>::default();
                    let capacity = if input.is_null() {
                        0
                    } else {
                        serde_json::from_value(input.clone())?
                    };
                    let port = local.channel(capacity);
                    let reader = local.scope();
                    if input.is_null() {
                        let _blocked = local.select(&reader, &[Choice::Receive(port)])?;
                        local.finish_local()?;
                        bail!("read without a producer succeeded")
                    }
                    let mut scopes = Scopes::new(ctx.context)?;
                    let root = scopes.root();
                    let deadline = scopes.timer(&root, Duration::from_secs(15))?;
                    let mut pending = vec![deadline.clone()];
                    for n in [2, 4, 6] {
                        pending.push(scopes.start_typed_activity(&root, ACT, &n)?);
                    }
                    let mut values = Vec::new();
                    while pending.len() > 1 {
                        let winner = scopes.when_any(&pending)?;
                        ensure!(winner != 0, "channel coordinator timed out");
                        let result = scopes.wait(&pending.remove(winner))?;
                        let sender = local.scope();
                        let send = local.select(
                            &sender,
                            &[Choice::Send(
                                port.clone(),
                                result.as_i64().context("result")?,
                            )],
                        )?;
                        let got = scopes.select_scoped(
                            &mut local,
                            &reader,
                            &[
                                Choice::Receive(port.clone()),
                                Choice::Task(deadline.clone()),
                            ],
                            |_, choice| match choice {
                                Selected::Received(value) => Some(*value),
                                _ => None,
                            },
                        )?;
                        values.push(got.context("channel coordinator timed out")?);
                        ensure!(matches!(send.outcome(), Some(Ok((_, Selected::Sent)))));
                    }
                    local.finish_local()?;
                    values.sort_unstable();
                    Ok(json!(values))
                })),
            )?;
            serve(&tasks, automatic(), async |_| {
                for input in [Value::Null, json!(0), json!(1)] {
                    let id = start(client, ORCH, None, input.clone()).await?;
                    let row = client.wait(&id, WAIT).await?;
                    if input.is_null() {
                        check(&row, &id, Status::Failed)?;
                        ensure!(
                            row.failure_details
                                .context("missing deadlock")?
                                .error_message
                                .contains("orchestration deadlock: channel operations are waiting with no pending durable work or external event receiver")
                        );
                    } else {
                        check(&row, &id, Status::Completed)?;
                        ensure!(row.decode_output::<Vec<i64>>()? == Some(vec![4, 8, 12]));
                    }
                    client.purge_orchestration_state(&id, None).await?;
                }
                Ok(())
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn concurrent_instances_join_all_activity_branches() -> Result<()> {
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            tasks.add_activity(
                ACT,
                "",
                Some(Box::new(|_, v| {
                    Ok(json!(2 * v.as_i64().context("number")?))
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "",
                &[ACT],
                Some(Box::new(|ctx, _| {
                    let mut scopes = Scopes::new(ctx.context)?;
                    let root = scopes.root();
                    let mut batch = ActivityBatch::default();
                    for i in 0..16 {
                        let mut call = ActivityCall::default();
                        call.input = Some(i.to_string());
                        batch.spawn(&mut scopes, &root, ACT, call)?;
                    }
                    let results = batch.join(&mut scopes)?;
                    ensure!(results.len() == 16);
                    let mut total = 0_i64;
                    for v in results {
                        total += v.as_i64().context("missing branch result")?;
                    }
                    Ok(json!(total))
                })),
            )?;
            let opts = WorkerOptions {
                activities: 16,
                orchestrations: 16,
                ..automatic()
            };
            serve(&tasks, opts, async |_| {
                let mut ids = Vec::new();
                for _ in 0..16 {
                    ids.push(start(client, ORCH, None, Value::Null).await?);
                }
                let mut waits = tokio::task::JoinSet::new();
                for id in ids {
                    let mut reader = client.clone();
                    waits.spawn(async move {
                        let row = reader.wait(&id, WAIT).await?;
                        check(&row, &id, Status::Completed)?;
                        ensure!(row.output.as_deref() == Some("240"));
                        Ok::<_, anyhow::Error>(id)
                    });
                }
                while let Some(result) = waits.join_next().await {
                    let id = result??;
                    client.purge_orchestration_state(&id, None).await?;
                }
                Ok(())
            })
            .await
        })
        .await
    }

    #[tokio::test]
    async fn converter_crosses_activity_and_version_boundary() -> Result<()> {
        struct Number;
        impl DataConverter<Value> for Number {
            fn serialize(&self, value: Option<&Value>) -> Result<Option<String>> {
                Ok(Some(format!(
                    "dts:{}",
                    value.and_then(Value::as_i64).context("integer required")?
                )))
            }
            fn deserialize(&self, wire: Option<&str>) -> Result<Decoded<Value>> {
                let number = wire
                    .and_then(|v| v.strip_prefix("dts:"))
                    .context("missing converter prefix")?
                    .parse::<i64>()?;
                self.coerce(json!(number))
            }
            fn coerce(&self, value: Value) -> Result<Decoded<Value>> {
                ensure!(value.is_i64());
                Ok(Decoded::Typed(value))
            }
        }
        isolated(async |client| {
            let near = EntityId::new(ENTITY, &Uuid::new_v4().to_string())?;
            let far = EntityId::new(ENTITY, &Uuid::new_v4().to_string())?;
            let mut tasks = TaskRegistry::default();
            tasks.add_activity(
                ACT,
                "1.0",
                Some(Box::new(|ctx, v| {
                    ensure!(ctx.activity.version == "1.0");
                    Ok(json!(v.as_i64().context("missing activity input")? + 1))
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "1.0",
                &[ACT],
                Some(Box::new(|ctx, v| {
                    let value = ctx.call_activity(ACT, &v, None)?;
                    ctx.context.continue_as_new(ContinueAsNew {
                        input: Some(value),
                        new_version: Some("2.0".into()),
                        ..Default::default()
                    })?;
                    Ok(Value::Null)
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "2.0",
                &[],
                Some(Box::new(move |ctx, v| {
                    // The child, the entity call and both signals use the converter too.
                    let options = ChildOptions {
                        version: Some("3.0".into()),
                        input: Number.serialize(Some(&v))?,
                        ..Default::default()
                    };
                    let added = ctx.call_child(ORCH, &options, None)?;
                    let doubled = ctx.call_entity(&near, "double", Some(&added))?;
                    ctx.signal_entity(&near, "forward", Some(&doubled))?;
                    Ok(doubled)
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "3.0",
                &[],
                Some(Box::new(|_, v| {
                    Ok(json!(v.as_i64().context("missing child input")? + 1))
                })),
            )?;
            let (arrived, mut arrivals) = mpsc::unbounded_channel();
            tasks.add_entity(
                ENTITY,
                Some(Box::new(move |ctx| {
                    let value = ctx.input::<i64>()?;
                    ctx.delete_state();
                    match ctx.operation() {
                        "double" => return Ok(Some(json!(value * 2))),
                        "forward" => ctx.signal(&far, "arrive", Some(json!(value + 1)), None)?,
                        "arrive" => arrived.send(value)?,
                        _ => bail!("unexpected operation"),
                    }
                    Ok(None)
                })),
            )?;
            let opts = WorkerOptions {
                policy: VersionPolicy::new(VersionMatch::Any, "", "1.0"),
                ..automatic()
            };
            configured(
                RegistryWorker::new(&tasks).with_data_converter(&Number),
                opts,
                async |_| {
                    let mut request = start_request(&Uuid::new_v4().to_string(), ORCH, None, None)?;
                    request.input = Number.serialize(Some(&json!(1)))?;
                    let id = client.with_default_version("1.0").schedule(request).await?;
                    let row = client.wait(&id, WAIT).await?;
                    check(&row, &id, Status::Completed)?;
                    ensure!(row.version.as_deref() == Some("2.0"));
                    ensure!(
                        Number.deserialize(row.output.as_deref())?.into_typed()? == Some(json!(6))
                    );
                    let arrived = timeout(WAIT, arrivals.recv()).await?;
                    ensure!(arrived == Some(7), "a signal lost its value: {arrived:?}");
                    client.purge_orchestration_state(&id, None).await?;
                    Ok(())
                },
            )
            .await
        })
        .await
    }

    #[tokio::test]
    async fn completion_budget_replaces_oversized_actions_once() -> Result<()> {
        for small in [false, true] {
            isolated(async |client| {
                let mut tasks = TaskRegistry::default();
                let calls = Arc::new(AtomicUsize::new(0));
                let dispatched = calls.clone();
                tasks.add_activity(
                    ACT,
                    "",
                    Some(Box::new(move |_, _| {
                        dispatched.fetch_add(1, SeqCst);
                        bail!("oversized action dispatched")
                    })),
                )?;
                tasks.add_orchestrator(
                    ORCH,
                    "",
                    &[ACT],
                    Some(Box::new(move |ctx, _| {
                        if small {
                            return ctx.call_activity(ACT, &"x".repeat(96 * 1024), None);
                        }
                        let mut scopes = Scopes::new(ctx.context)?;
                        let root = scopes.root();
                        let input = "x".repeat(2 * 1024 * 1024);
                        let a = scopes.start_typed_activity(&root, ACT, &input)?;
                        let b = scopes.start_typed_activity(&root, ACT, &input)?;
                        scopes.wait(&a)?;
                        scopes.wait(&b)
                    })),
                )?;
                let worker_id = Uuid::new_v4().to_string();
                let connection = if small {
                    use durabletask::{
                        connection_options::ConnectionOptions, resource_id::AsyncCredential,
                    };
                    let mut config = ConnectionOptions::<AsyncCredential>::parse(
                        &format!(
                            "Endpoint=http://127.0.0.1:{};TaskHub={};Authentication=None",
                            super::emulator_port()?,
                            hub()
                        ),
                        None,
                    )?;
                    config.worker_id = worker_id.clone();
                    config.limits.max_send_bytes = 64 * 1024;
                    config
                        .connect(
                            None,
                            |_| bail!("anonymous emulator required"),
                            Arc::new(|| 0),
                        )
                        .await?
                } else {
                    emulator().await?
                };
                configured_on(
                    RegistryWorker::new(&tasks),
                    automatic(),
                    connection,
                    worker_id,
                    async |events| {
                        let id = start(client, ORCH, None, Value::Null).await?;
                        let reply = events.turn().await?;
                        ensure!(
                            reply.actions.len() == 1 && terminal(&reply)? == Some(Status::Failed)
                        );
                        let row = client.wait(&id, WAIT).await?;
                        check(&row, &id, Status::Failed)?;
                        let details = row.failure_details.context("missing bound failure")?;
                        ensure!(
                            details.error_type == "OrchestratorResponseTooLarge"
                                && details.is_non_retriable
                        );
                        ensure!(details.error_message.contains(if small {
                            "0.06 MiB worker completion bound"
                        } else {
                            "large-payload externalization"
                        }));
                        ensure!(calls.load(SeqCst) == 0);
                        events.empty()?;
                        client.purge_orchestration_state(&id, None).await?;
                        Ok(())
                    },
                )
                .await
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn oversized_result_fails_once_and_preserves_entity_checkpoint() -> Result<()> {
        for entity in [false, true] {
            isolated(async |client| {
                let mut tasks = TaskRegistry::default();
                let count = Arc::new(AtomicUsize::new(0));
                let executions = count.clone();
                let target = EntityId::new(ENTITY, &Uuid::new_v4().to_string())?;
                if entity {
                    tasks.add_entity(
                        ENTITY,
                        Some(Box::new(move |ctx| {
                            let old = ctx.state::<i64>()?.unwrap_or_default();
                            match ctx.operation() {
                                "increment" => {
                                    ctx.set_state(&(old + 1))?;
                                    Ok(None)
                                }
                                "big" => {
                                    executions.fetch_add(1, SeqCst);
                                    ctx.set_state(&(old + 1))?;
                                    Ok(Some(json!("x".repeat(5 << 20))))
                                }
                                "count" => Ok(Some(json!(old))),
                                "clear" => {
                                    ctx.delete_state();
                                    Ok(None)
                                }
                                _ => bail!("unexpected operation"),
                            }
                        })),
                    )?;
                } else {
                    tasks.add_activity(
                        ACT,
                        "",
                        Some(Box::new(move |_, _| {
                            executions.fetch_add(1, SeqCst);
                            Ok(json!("x".repeat(5 << 20)))
                        })),
                    )?;
                }
                tasks.add_orchestrator(
                    ORCH,
                    "",
                    &[ACT],
                    Some(Box::new(move |ctx, _| {
                        if entity {
                            ctx.context.call_entity(&target, "increment", None)?;
                            let Err(error) = ctx.context.call_entity(&target, "big", None) else {
                                bail!("oversized call succeeded")
                            };
                            let Some(details) =
                                durabletask::local_host::entity_call_failure(&error)
                            else {
                                return Err(error);
                            };
                            ensure!(
                                details.error_type == "EntityResultTooLarge"
                                    && details.is_non_retriable
                            );
                            let old = ctx.context.call_entity(&target, "count", None)?;
                            ctx.context.call_entity(&target, "clear", None)?;
                            return Ok(old);
                        }
                        let mut scopes = Scopes::new(ctx.context)?;
                        let root = scopes.root();
                        let task = scopes.start_activity(&root, ACT, &ActivityCall::default())?;
                        let Err(error) = scopes.wait(&task) else {
                            bail!("oversized activity succeeded")
                        };
                        let Some(DurableError::TaskFailed { details, .. }) =
                            error.downcast_ref::<DurableError>()
                        else {
                            return Err(error);
                        };
                        Ok(json!([details.error_type, details.is_non_retriable]))
                    })),
                )?;
                let mut worker = emulator().await?;
                let (run, handle) = worker_run();
                let worker_id = Uuid::new_v4().to_string();
                let drive = tasks.run_worker(&mut worker, &worker_id, automatic(), run, |_| true);
                let manage = async {
                    let id = start(client, ORCH, None, Value::Null).await?;
                    let row = client.wait(&id, WAIT).await?;
                    check(&row, &id, Status::Completed)?;
                    ensure!(
                        row.decode_output::<Value>()?
                            == Some(if entity {
                                json!(1)
                            } else {
                                json!(["ActivityResponseTooLarge", true])
                            })
                    );
                    ensure!(count.load(SeqCst) == 1);
                    client.purge_orchestration_state(&id, None).await?;
                    handle.stop();
                    Ok::<_, anyhow::Error>(())
                };
                tokio::try_join!(drive, manage)?;
                ensure!(handle.wait().await == WorkerExit::Drained);
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    fn signal_workflow() -> Result<TaskRegistry> {
        let mut tasks = TaskRegistry::default();
        tasks.add_orchestrator(
            ORCH,
            "",
            &[],
            Some(Box::new(|ctx, input| {
                if input == 0 {
                    {
                        let mut scopes = Scopes::new(ctx.context)?;
                        let root = scopes.root();
                        let pending = scopes.listen(&root, "work")?;
                        let timer = scopes.timer(&root, Duration::from_secs(1))?;
                        ensure!(
                            scopes.when_any(&[pending, timer])? == 1,
                            "signal beat timer"
                        );
                    }
                    ctx.context.continue_as_new(ContinueAsNew {
                        input: Some(json!(1)),
                        keep_events: true,
                        new_version: None,
                    })?;
                    return Ok(Value::Null);
                }
                let mut received = Vec::new();
                let now = |t: prost_types::Timestamp| {
                    i128::from(t.seconds) * 1_000_000_000 + i128::from(t.nanos)
                };
                let deadline = now(ctx.context.current_utc_datetime()?) + 10_000_000_000;
                let names = ["work", "other"];
                while received.len() < 6 {
                    let remaining = (deadline - now(ctx.context.current_utc_datetime()?)).max(0);
                    let Some((which, value)) = ctx
                        .context
                        .wait_any_event(&names, Duration::from_nanos(remaining.try_into()?))?
                    else {
                        return Ok(json!({"received":received,"deadline":true}));
                    };
                    received.push(format!(
                        "{}={}",
                        names[which],
                        value.as_str().context("non-string signal")?
                    ));
                }
                Ok(json!({"received":received,"deadline":false}))
            })),
        )?;
        Ok(tasks)
    }

    fn queued_signals(id: &str) -> Vec<(&'static str, String)> {
        ["work", "other", "work", "other", "work", "work"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| (name, format!("{id}-{i}")))
            .collect()
    }

    #[tokio::test]
    async fn signals_follow_timer_across_resume_and_worker_handoff() -> Result<()> {
        for fresh in [false, true] {
            isolated(async |client| {
                let tasks = signal_workflow()?;
                let id = start(client, ORCH, None, json!(0)).await?;
                let signals = queued_signals(&id);
                let expected: Vec<_> = signals.iter().map(|(k, v)| format!("{k}={v}")).collect();
                let mut probe = ReplayProbe::new(emulator().await?, &id, signals, fresh);
                probe.drive(&tasks).await?;
                if fresh {
                    ensure!(probe.committed && !probe.resumed && probe.first_execution.is_none());
                    probe.client = emulator().await?;
                    client.resume(&id, None).await?;
                    probe.resumed = true;
                    probe.drive(&tasks).await?;
                }
                ensure!(probe.suspended_timer && probe.committed && probe.resumed);
                let initial = probe
                    .first_execution
                    .context("missing acknowledged rollover")?;
                ensure!(!initial.is_empty() && probe.carried == expected);
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Completed)?;
                let last = row
                    .execution_id
                    .as_deref()
                    .context("missing new execution")?;
                ensure!(
                    !last.is_empty()
                        && last != initial
                        && probe.last_execution.as_deref() == Some(last)
                );
                ensure!(
                    row.decode_output::<Value>()?
                        == Some(json!({"received":expected,"deadline":false}))
                );
                client.purge_orchestration_state(&id, None).await?;
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_settlement_retires_stream_and_rejects_stale_lease() -> Result<()> {
        use durabletask::{
            worker_completion::Delivery,
            worker_filters::Admission,
            worker_options::Registry,
            worker_sessions::{Job, WorkerSessions},
        };
        use std::sync::Mutex as StdMutex;
        isolated(async |client| {
            let mut tasks = TaskRegistry::default();
            let count = Arc::new(AtomicUsize::new(0));
            let calls = count.clone();
            tasks.add_activity(
                ACT,
                "",
                Some(Box::new(move |_, _| {
                    Ok(json!(calls.fetch_add(1, SeqCst) + 1))
                })),
            )?;
            tasks.add_orchestrator(
                ORCH,
                "",
                &[ACT],
                Some(Box::new(|ctx, _| {
                    ctx.context
                        .call_activity(ACT, &ActivityCall::default(), None)
                })),
            )?;
            let tasks = Arc::new(tasks);
            let admission = Arc::new(Admission::new(
                WorkerOptions {
                    retry_attempts: 1,
                    ..automatic()
                },
                Registry {
                    orchestrations: &[(ORCH, "")],
                    activities: &[(ACT, "")],
                    entities: &[],
                },
                None,
            )?);
            let mut sessions =
                WorkerSessions::new(admission.subscription.clone()).recover_unconfirmed(true);
            let previous = Arc::new(StdMutex::new(None::<wire::ActivityResponse>));
            let abandoned = Arc::new(AtomicUsize::new(0));
            let rejected = Arc::new(AtomicBool::new(false));
            let id = start(client, ORCH, None, Value::Null).await?;
            let worker = Uuid::new_v4().to_string();
            let mut streams = 0;
            loop {
                let mut intake = emulator().await?;
                let completion = intake.clone();
                let (generation, control) = sessions.begin();
                streams += 1;
                ensure!(streams <= 2, "unexpected additional recovery");
                // The controller owns the fault injector and its borrowing RPC
                // callbacks. The generation owns each lease until the reply.
                let (tx, mut deliveries) = mpsc::unbounded_channel();
                let owner = generation.run_on(
                    &mut intake,
                    &worker,
                    move |job| {
                        let (reply, outcome) = tokio::sync::oneshot::channel();
                        let sent = tx.send((job, reply)).is_ok();
                        async move {
                            ensure!(sent, "settlement controller stopped");
                            outcome.await.context("missing settlement outcome")?
                        }
                    },
                    std::future::pending(),
                );
                tokio::pin!(owner);
                let dispatch = |job: Job| {
                    let mut io = completion.clone();
                    let tasks = tasks.clone();
                    let admission = admission.clone();
                    let previous = previous.clone();
                    let abandoned = abandoned.clone();
                    let rejected = rejected.clone();
                    let control = control.clone();
                    let expected = id.clone();
                    async move {
                        if let Job::Execute(item) = &job
                            && let Some(Request::ActivityRequest(req)) = &item.request
                        {
                            ensure!(
                                req.name == ACT
                                    && req
                                        .orchestration_instance
                                        .as_ref()
                                        .is_some_and(|v| v.instance_id == expected)
                            );
                            let mut response = tasks.executor().activity(req.clone())?;
                            response.completion_token = item.completion_token.clone();
                            let token = response.completion_token.clone();
                            let old = previous
                                .lock()
                                .expect("lease observer poisoned")
                                .replace(response.clone());
                            if let Some(old) = old {
                                ensure!(
                                    old.completion_token != token
                                        && old.task_id == response.task_id
                                );
                                let err = io
                                    .settle(Settlement::Activity(old))
                                    .await
                                    .expect_err("old completion committed");
                                ensure!(
                                    err.downcast_ref::<tonic::Status>()
                                        .is_some_and(|s| s.code() == tonic::Code::NotFound)
                                );
                                rejected.store(true, SeqCst);
                                return job
                                    .dispatch(&admission, &mut io, async move |_| {
                                        Ok(Settlement::Activity(response))
                                    })
                                    .await;
                            }
                            return Delivery::Activity(response)
                                .send_with(
                                    &admission.subscription,
                                    async |rpc| {
                                        match rpc {
                                            Settlement::Activity(r) => {
                                                ensure!(r.completion_token == token)
                                            }
                                            Settlement::Abandon(item) => {
                                                ensure!(
                                                    item.completion_token == token
                                                        && matches!(
                                                            item.request,
                                                            Some(Request::ActivityRequest(_))
                                                        )
                                                );
                                                abandoned.fetch_add(1, SeqCst);
                                            }
                                            _ => bail!("incorrect fallback method"),
                                        }
                                        Err(tonic::Status::unavailable(
                                            "settlement did not reach the scheduler",
                                        )
                                        .into())
                                    },
                                    async |_| {},
                                )
                                .await;
                        }
                        let mut done = false;
                        let outcome = job
                            .dispatch(&admission, &mut io, async |item: wire::WorkItem| {
                                let Some(Request::OrchestratorRequest(req)) = item.request else {
                                    bail!("unexpected work")
                                };
                                let response = tasks.executor().orchestrate(req)?;
                                done = terminal(&response)?.is_some();
                                Ok(Settlement::Orchestration(response))
                            })
                            .await?;
                        if done {
                            control.stop();
                        }
                        Ok(outcome)
                    }
                };
                let report = loop {
                    tokio::select! {
                        result = &mut owner => break result?,
                        Some((job, reply)) = deliveries.recv() => {
                            let outcome = dispatch(job).await;
                            ensure!(reply.send(outcome).is_ok(), "lease retired before reply");
                        }
                    }
                };
                if streams == 1 {
                    ensure!(
                        report.unconfirmed == 1
                            && report.reconnect_after.is_some()
                            && abandoned.load(SeqCst) == 1
                    );
                } else {
                    ensure!(
                        report.unconfirmed == 0
                            && report.reconnect_after.is_none()
                            && report.completed == 2
                    );
                    break;
                }
            }
            ensure!(
                streams == 2
                    && rejected.load(SeqCst)
                    && count.load(SeqCst) == 2
                    && abandoned.load(SeqCst) == 1
            );
            let row = client.wait(&id, WAIT).await?;
            check(&row, &id, Status::Completed)?;
            ensure!(row.decode_output::<i64>()? == Some(2));
            client.purge_orchestration_state(&id, None).await?;
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn one_event_budget_redelivers_all_sixty_four_values() -> Result<()> {
        use durabletask::{
            Context, Workflow,
            payload::PayloadCodec,
            turn_history::{Limits, Turn},
            worker_filters::Admission,
            worker_options::Registry,
        };
        struct Collect(AtomicUsize);
        impl Workflow for Collect {
            const NAME: &'static str = ORCH;
            const VERSION: &'static str = "1";
            const ACTIVITIES: &'static [&'static str] = &[ACT];
            fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
                ctx.call_activity(ACT, &ActivityCall::default(), None)?;
                let mut items = Vec::new();
                for _ in 0..64 {
                    items.push(ctx.wait_event("value")?);
                }
                Ok(Value::Array(items))
            }
            fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
                self.0.fetch_add(1, SeqCst);
                Ok(Value::Null)
            }
        }
        isolated(async |client| {
            let admission = Admission::new(
                automatic(),
                Registry {
                    orchestrations: &[(ORCH, "1")],
                    activities: &[(ACT, "1")],
                    entities: &[],
                },
                None,
            )?;
            let flow = Collect(AtomicUsize::new(0));
            let (tx, rx) = mpsc::unbounded_channel();
            let mut observer = Observer {
                client: emulator().await?,
                tx,
            };
            let mut events = Events {
                rx,
                entity_seen: false,
            };
            let (run, handle) = worker_run();
            let worker = Uuid::new_v4().to_string();
            let drive = admission.run(
                &mut observer,
                &worker,
                run,
                async |item: wire::WorkItem| match item.request.context("missing delivery")? {
                    Request::OrchestratorRequest(req) => {
                        let turn = Turn::new(
                            req,
                            Limits {
                                max_events_per_turn: 1,
                                ..Default::default()
                            },
                        );
                        Ok(Settlement::Orchestration(turn.replay(&flow)?.response))
                    }
                    Request::ActivityRequest(req) => Ok(Settlement::Activity(
                        PayloadCodec::disabled()
                            .activity_response(
                                &flow,
                                req,
                                item.completion_token,
                                WorkerLimits::default(),
                            )
                            .await?,
                    )),
                    _ => bail!("unexpected kind"),
                },
                |_| true,
            );
            let manage = async {
                let id = start(client, ORCH, Some("1"), Value::Null).await?;
                events.turn().await?;
                events.activity(ACT).await?;
                events.turn().await?;
                client.suspend(&id, None).await?;
                events.turn().await?;
                check(
                    &client.get(&id, false).await?.context("instance missing")?,
                    &id,
                    Status::Suspended,
                )?;
                let mut raises = tokio::task::JoinSet::new();
                for i in 0..64 {
                    let mut client = client.clone();
                    let id = id.clone();
                    raises.spawn(
                        async move { client.raise_event(&id, "value", Some(json!(i))).await },
                    );
                }
                while let Some(result) = raises.join_next().await {
                    result??;
                }
                client.resume(&id, None).await?;
                let mut partial = 0;
                loop {
                    let reply = events.turn().await?;
                    if let Some(count) = reply.num_events_processed {
                        ensure!(count == 1);
                        partial += 1;
                    }
                    if terminal(&reply)?.is_some() {
                        break;
                    }
                }
                ensure!(
                    partial > 0 && flow.0.load(SeqCst) == 1,
                    "no partial batch or duplicate activity"
                );
                let row = client.wait(&id, WAIT).await?;
                check(&row, &id, Status::Completed)?;
                let mut values = row.decode_output::<Vec<i32>>()?.context("missing ledger")?;
                values.sort_unstable();
                ensure!(values == (0..64).collect::<Vec<_>>());
                client.purge_orchestration_state(&id, None).await?;
                handle.stop();
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(drive, manage)?;
            ensure!(handle.wait().await == WorkerExit::Drained);
            Ok(())
        })
        .await
    }

    // Record the admitted history, including streamed records. The probe only
    // advances after CompleteOrchestratorTask succeeds on the real connection.
    type PendingTurn = std::rc::Rc<std::cell::RefCell<Option<wire::OrchestratorRequest>>>;
    struct ReplayProbe {
        client: Client,
        id: String,
        signals: Vec<(&'static str, String)>,
        fresh: bool,
        pending: PendingTurn,
        stop: std::rc::Rc<std::cell::Cell<bool>>,
        held: bool,
        suspended_timer: bool,
        committed: bool,
        resumed: bool,
        first_execution: Option<String>,
        last_execution: Option<String>,
        carried: Vec<String>,
    }
    fn raised(events: &[wire::HistoryEvent]) -> Result<Vec<String>> {
        events
            .iter()
            .filter_map(|record| match &record.event_type {
                Some(Event::EventRaised(e)) => Some(e),
                _ => None,
            })
            .map(|e| {
                let v: String =
                    serde_json::from_str(e.input.as_deref().context("missing event value")?)?;
                Ok(format!("{}={v}", e.name))
            })
            .collect()
    }
    impl ReplayProbe {
        fn new(
            client: Client,
            id: &str,
            signals: Vec<(&'static str, String)>,
            fresh: bool,
        ) -> Self {
            Self {
                client,
                id: id.into(),
                signals,
                fresh,
                pending: Default::default(),
                stop: Default::default(),
                held: false,
                suspended_timer: false,
                committed: false,
                resumed: false,
                first_execution: None,
                last_execution: None,
                carried: Vec::new(),
            }
        }
        async fn drive(&mut self, tasks: &TaskRegistry) -> Result<()> {
            let (run, handle) = worker_run();
            let stop = self.stop.clone();
            stop.set(false);
            let opts = WorkerOptions {
                retry_attempts: 1,
                ..automatic()
            };
            tasks
                .run_worker(self, &Uuid::new_v4().to_string(), opts, run, |_| {
                    !stop.get()
                })
                .await?;
            ensure!(stop.get() && handle.wait().await == WorkerExit::Drained);
            Ok(())
        }
    }
    impl WorkerIntake for ReplayProbe {
        type Stream = (<Client as WorkerIntake>::Stream, PendingTurn);
        async fn open(
            &mut self,
            id: &str,
            request: wire::GetWorkItemsRequest,
            policy: WorkerPolicy,
        ) -> Result<Self::Stream> {
            Ok((
                self.client.open(id, request, policy).await?,
                self.pending.clone(),
            ))
        }
        async fn receive(
            stream: &mut Self::Stream,
            policy: WorkerPolicy,
        ) -> Result<Option<wire::WorkItem>> {
            let item = Client::receive(&mut stream.0, policy)
                .await?
                .context("rollover stream closed")?;
            if let Some(Request::OrchestratorRequest(req)) = &item.request {
                ensure!(
                    stream.1.replace(Some(req.clone())).is_none(),
                    "overlapping delivery"
                );
            }
            Ok(Some(item))
        }
    }
    impl WorkerIo for ReplayProbe {
        async fn history(
            &mut self,
            request: wire::OrchestratorRequest,
            limits: WorkerLimits,
            policy: WorkerPolicy,
        ) -> Result<wire::OrchestratorRequest> {
            let restored = WorkerIo::history(&mut self.client, request, limits, policy).await?;
            self.pending.replace(Some(restored.clone()));
            Ok(restored)
        }
        async fn settle(&mut self, rpc: Settlement) -> Result<()> {
            let Settlement::Orchestration(reply) = rpc else {
                bail!("unexpected settlement")
            };
            let request = self.pending.take().context("missing original delivery")?;
            ensure!(
                request.instance_id == self.id
                    && reply.instance_id == self.id
                    && !request.requires_history_streaming
            );
            ensure!(reply.num_events_processed.is_none());
            let status = terminal(&reply)?;
            if !self.held {
                ensure!(
                    reply.actions.len() == 1
                        && matches!(
                            reply.actions[0].orchestrator_action_type,
                            Some(Action::CreateTimer(_))
                        )
                );
                self.client
                    .suspend(&self.id, Some("buffer the timer".into()))
                    .await?;
                self.held = true;
            }
            let fired = request
                .new_events
                .iter()
                .any(|e| matches!(e.event_type, Some(Event::TimerFired(_))));
            let mut history = request.past_events;
            history.extend(request.new_events);
            let pin = execution(&history)?.to_owned();
            let carry = if status == Some(Status::ContinuedAsNew) {
                let Some(Action::CompleteOrchestration(end)) = reply
                    .actions
                    .last()
                    .and_then(|a| a.orchestrator_action_type.as_ref())
                else {
                    bail!("missing rollover")
                };
                raised(&end.carryover_events)?
            } else {
                Vec::new()
            };
            self.client.settle(Settlement::Orchestration(reply)).await?;
            if fired {
                ensure!(
                    status.is_none()
                        && history
                            .iter()
                            .any(|e| matches!(e.event_type, Some(Event::ExecutionSuspended(_))))
                );
                self.suspended_timer = true;
                for (name, value) in &self.signals {
                    self.client
                        .raise_event(&self.id, name, Some(json!(value)))
                        .await?;
                }
            }
            let expected: Vec<_> = self
                .signals
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect();
            if !self.committed && self.suspended_timer && raised(&history)? == expected {
                ensure!(status.is_none());
                self.committed = true;
                if self.fresh {
                    self.stop.set(true);
                } else {
                    self.client.resume(&self.id, None).await?;
                    self.resumed = true;
                }
            }
            match status {
                Some(Status::ContinuedAsNew) => {
                    ensure!(self.resumed && self.first_execution.is_none());
                    let timer = history
                        .iter()
                        .position(|e| matches!(e.event_type, Some(Event::TimerFired(_))))
                        .context("timer missing")?;
                    let first = history
                        .iter()
                        .position(|e| matches!(e.event_type, Some(Event::EventRaised(_))))
                        .context("signal missing")?;
                    ensure!(timer < first && raised(&history)? == expected);
                    self.first_execution = Some(pin);
                    self.carried = carry;
                }
                Some(Status::Completed) => {
                    self.last_execution = Some(pin);
                    self.stop.set(true);
                }
                Some(other) => bail!("unexpected status {other:?}"),
                None => {}
            }
            Ok(())
        }
    }
}
