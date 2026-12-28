//! Exercise Python-compatible recovery through the SDK replay and wire boundaries.
use anyhow::{Error, Result};
use durabletask::{
    Context, Retry, Workflow,
    dispatch_recovery::{Exception, Settlement, Signal, dispatch, replay},
    wire::{
        self, history_event::EventType as Event,
        orchestrator_action::OrchestratorActionType as Action, work_item::Request,
    },
};
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Default)]
struct Stream {
    completed: Vec<wire::OrchestratorResponse>,
    abandoned: Vec<wire::AbandonOrchestrationTaskRequest>,
    rejection: Option<Exception>,
    reset_error: Option<Exception>,
    resets: usize,
    logs: Vec<(String, Option<Exception>)>,
}
impl Settlement for Stream {
    async fn complete(&mut self, response: wire::OrchestratorResponse) -> Result<()> {
        self.completed.push(response);
        self.rejection.take().map_or(Ok(()), |e| Err(e.into()))
    }
    async fn abandon(&mut self, request: wire::AbandonOrchestrationTaskRequest) -> Result<()> {
        self.abandoned.push(request);
        self.rejection.take().map_or(Ok(()), |e| Err(e.into()))
    }
}

fn delivery(ready: bool) -> wire::WorkItem {
    let event = |kind| wire::HistoryEvent {
        event_id: -1,
        event_type: Some(kind),
        ..Default::default()
    };
    let mut events = vec![
        event(Event::OrchestratorStarted(Default::default())),
        event(Event::ExecutionStarted(wire::ExecutionStartedEvent {
            name: Flow::NAME.into(),
            version: Some(Flow::VERSION.into()),
            ..Default::default()
        })),
    ];
    if ready {
        events.push(event(Event::EventRaised(wire::EventRaisedEvent {
            name: "ready".into(),
            input: None,
        })));
    }
    wire::WorkItem {
        completion_token: "original-token".into(),
        request: Some(Request::OrchestratorRequest(wire::OrchestratorRequest {
            instance_id: "case".into(),
            new_events: events,
            ..Default::default()
        })),
    }
}

enum Flow {
    Raise(Exception),
    CancelAfterWait(Exception),
    Convert(Exception, bool),
    Wait,
    Schedule,
    Healthy,
}
impl Workflow for Flow {
    const NAME: &'static str = "dispatch";
    const VERSION: &'static str = "v1";
    const ACTIVITIES: &'static [&'static str] = &["work"];
    fn run(&self, ctx: &mut Context<'_>, _: Value) -> Result<Value> {
        match self {
            Self::Raise(e) => Err(e.clone().into()),
            Self::CancelAfterWait(e) => {
                ctx.wait_event("ready").unwrap_err();
                Err(e.clone().into())
            }
            Self::Convert(e, resume) => {
                if *resume {
                    ctx.wait_event("ready")?;
                }
                ctx.complete_with::<Value>(|_| Err(e.clone().into()))
            }
            Self::Schedule => {
                ctx.set_status(json!("waiting"));
                ctx.activity(
                    "work",
                    Value::Null,
                    Retry {
                        attempts: 1,
                        delay: Duration::ZERO,
                    },
                )
            }
            Self::Wait => ctx.wait_event("ready"),
            Self::Healthy => Ok(json!("healthy")),
        }
    }
    fn activity(&self, _: &str, _: i32, _: &str, _: Value) -> Result<Value> {
        unreachable!()
    }
}

impl Stream {
    async fn run(&mut self, flow: Flow, cleanup: Option<Exception>) -> Result<()> {
        let item = delivery(matches!(flow, Flow::Convert(..)));
        self.send(item, |request, log| {
            replay(
                &flow,
                request,
                || cleanup.map_or(Ok(()), |e| Err(e.into())),
                log,
            )
            .map(Some)
        })
        .await
    }
    async fn send(
        &mut self,
        item: wire::WorkItem,
        prepare: impl FnOnce(
            wire::OrchestratorRequest,
            &mut dyn FnMut(&str, &Error),
        ) -> Result<Option<wire::OrchestratorResponse>>,
    ) -> Result<()> {
        let mut resets = 0;
        let reset_error = self.reset_error.take();
        let mut logs = Vec::new();
        let result = dispatch(
            self,
            item,
            prepare,
            || {
                resets += 1;
                reset_error.map_or(Ok(()), |e| Err(e.into()))
            },
            |message, error| {
                logs.push((
                    message.to_owned(),
                    error.downcast_ref::<Exception>().cloned(),
                ))
            },
        )
        .await;
        self.resets += resets;
        self.logs.extend(logs);
        result
    }
    fn response(&self) -> &wire::OrchestratorResponse {
        assert!(self.abandoned.is_empty());
        assert_eq!(self.resets, 0);
        assert_eq!(self.completed.len(), 1);
        let response = &self.completed[0];
        assert_eq!(response.completion_token, "original-token");
        assert_eq!(response.instance_id, "case");
        response
    }
    fn failure(&self) -> &wire::TaskFailureDetails {
        self.failure_with_status(None)
    }
    fn failure_with_status(&self, status: Option<&str>) -> &wire::TaskFailureDetails {
        let response = self.response();
        assert_eq!(response.custom_status.as_deref(), status);
        assert_eq!(response.actions.len(), 1);
        let Some(Action::CompleteOrchestration(end)) =
            &response.actions[0].orchestrator_action_type
        else {
            panic!("missing terminal decision")
        };
        assert_eq!(
            end.orchestration_status,
            i32::from(wire::OrchestrationStatus::Failed)
        );
        end.failure_details.as_ref().unwrap()
    }
    fn abandoned_once(&self) {
        assert!(self.completed.is_empty());
        assert_eq!(
            self.abandoned,
            [wire::AbandonOrchestrationTaskRequest {
                completion_token: "original-token".into()
            }]
        );
    }
    fn logged(&self, e: &Exception) -> bool {
        self.logs
            .iter()
            .any(|(_, seen)| seen.as_ref().is_some_and(|x| x.same(e)))
    }
}

fn unexpected(message: &str) -> Exception {
    Exception::unexpected("example.TeardownExit", message, "raise error")
}
fn ordinary(message: &str) -> Exception {
    Exception::ordinary("builtins.ValueError", message, "")
}
fn signals() -> Vec<Exception> {
    use Signal::{Cancel, Close, Exit, Interrupt};
    let cancel = Exception::signal(Cancel, "cancel");
    let exit = Exception::signal(Exit, "exit");
    let interrupt = Exception::signal(Interrupt, "interrupt");
    let close = Exception::signal(Close, "close");
    let nested = |e| Exception::group("inner", vec![e]);
    vec![
        cancel.clone(),
        exit.clone(),
        interrupt.clone(),
        close.clone(),
        Exception::group("grouped cancellation", vec![cancel.clone()]),
        Exception::group("mixed", vec![ordinary("ordinary"), cancel]),
        Exception::group("nested", vec![unexpected("unexpected"), nested(exit)]),
        Exception::group(
            "nested interrupt",
            vec![
                Exception::group("ordinary", vec![ordinary("ordinary")]),
                nested(interrupt),
            ],
        ),
        Exception::group(
            "nested generator exit",
            vec![nested(close), unexpected("unexpected")],
        ),
    ]
}
fn original(result: Result<()>, expected: &Exception) {
    assert!(
        result
            .unwrap_err()
            .downcast_ref::<Exception>()
            .unwrap()
            .same(expected)
    );
}

#[tokio::test]
async fn control_flow_abandons_the_original_lease_before_propagation() {
    for (index, e) in signals().into_iter().enumerate() {
        for (flow, cleanup) in [
            (Flow::Raise(e.clone()), None),
            (Flow::Convert(e.clone(), false), None),
            (Flow::Wait, Some(e.clone())),
        ] {
            if cleanup.is_some() && matches!(index, 0 | 3) {
                continue;
            }
            let mut stream = Stream::default();
            original(stream.run(flow, cleanup).await, &e);
            stream.abandoned_once();
            assert_eq!(stream.resets, 0);
        }
    }
}

#[tokio::test]
async fn conversion_failure_keeps_the_exception_and_trace_before_and_after_wait() {
    for resume in [false, true] {
        for (name, message) in [
            ("example.TeardownExit", "output serialization exited"),
            ("builtins.RuntimeError", "output serialization failed"),
            ("builtins.StopIteration", "output serialization stopped"),
        ] {
            let create = if name == "example.TeardownExit" {
                Exception::unexpected
            } else {
                Exception::ordinary
            };
            let mut stream = Stream::default();
            stream
                .run(
                    Flow::Convert(create(name, message, "raise self.error"), resume),
                    None,
                )
                .await
                .unwrap();
            let details = stream.failure();
            assert_eq!(details.error_type, name);
            assert_eq!(details.error_message, message);
            assert!(
                details
                    .stack_trace
                    .as_ref()
                    .unwrap()
                    .contains("raise self.error")
            );
        }
    }
}

#[tokio::test]
async fn unexpected_exit_discards_pending_work_and_logs_the_original() {
    let e = unexpected("deterministic dispatch failure");
    for (flow, cleanup, expected_id) in [
        (Flow::Raise(e.clone()), None, 1),
        (Flow::Schedule, Some(e.clone()), 2),
    ] {
        let mut stream = Stream::default();
        stream.run(flow, cleanup).await.unwrap();
        let details = stream.failure();
        assert_eq!(stream.response().actions[0].id, expected_id);
        assert_eq!(details.error_type, "example.TeardownExit");
        assert_eq!(details.error_message, "deterministic dispatch failure");
        assert!(
            details
                .stack_trace
                .as_ref()
                .unwrap()
                .contains("raise error")
        );
        assert!(stream.logged(&e));
    }
}

#[tokio::test]
async fn grouped_teardown_retains_both_causes() {
    let mut stream = Stream::default();
    stream
        .run(
            Flow::Wait,
            Some(Exception::group(
                "teardown",
                vec![unexpected("root cause"), ordinary("second cause")],
            )),
        )
        .await
        .unwrap();
    let details = stream.failure();
    assert_eq!(details.error_type, "builtins.BaseExceptionGroup");
    let trace = details.stack_trace.as_ref().unwrap();
    assert!(trace.contains("TeardownExit: root cause"));
    assert!(trace.contains("ValueError: second cause"));
}

#[tokio::test]
async fn ordinary_cleanup_preserves_suspension_while_base_groups_replace_it() {
    for base in [false, true] {
        for teardown in [false, true] {
            let second = if base {
                unexpected("unexpected exit")
            } else {
                Exception::ordinary("builtins.RuntimeError", "ordinary failure", "")
            };
            let group = Exception::group(
                "grouped failure",
                vec![
                    Exception::group(
                        "inner",
                        vec![ordinary("nested reason").with_note("nested note")],
                    ),
                    second,
                ],
            );
            let mut stream = Stream::default();
            let (flow, cleanup) = if teardown {
                (Flow::Schedule, Some(group))
            } else {
                (Flow::Raise(group), None)
            };
            stream.run(flow, cleanup).await.unwrap();
            if teardown && !base {
                let actions = &stream.response().actions;
                assert_eq!(actions.len(), 1);
                assert!(
                    matches!(&actions[0].orchestrator_action_type,Some(Action::ScheduleTask(a)) if a.name=="work")
                );
            } else {
                let details = stream.failure();
                assert_eq!(
                    details.error_type,
                    if base {
                        "builtins.BaseExceptionGroup"
                    } else {
                        "builtins.ExceptionGroup"
                    }
                );
                let trace = details.stack_trace.as_ref().unwrap();
                for reason in [
                    "ValueError: nested reason",
                    "nested note",
                    if base {
                        "TeardownExit: unexpected exit"
                    } else {
                        "RuntimeError: ordinary failure"
                    },
                ] {
                    assert!(trace.contains(reason));
                }
            }
        }
    }
}

#[tokio::test]
async fn uncertain_outcome_resets_once_without_conflicting_settlement() {
    for (cancelled, e) in [
        (
            false,
            Exception::ordinary("builtins.RuntimeError", "rpc failed", ""),
        ),
        (true, Exception::signal(Signal::Cancel, "rpc cancelled")),
    ] {
        for stage in ["prepare", "complete", "abandon"] {
            let mut stream = Stream {
                rejection: Some(if stage == "prepare" {
                    ordinary("abandon failed")
                } else {
                    e.clone()
                }),
                ..Default::default()
            };
            let result = stream
                .send(delivery(false), |req, log| match stage {
                    "prepare" => Err(e.clone().into()),
                    "complete" => replay(&Flow::Healthy, req, || Ok(()), log).map(Some),
                    _ => Ok(None),
                })
                .await;
            if cancelled {
                original(result, &e);
            } else {
                result.unwrap();
            }
            if stage == "complete" {
                assert!(stream.abandoned.is_empty());
                assert_eq!(stream.completed.len(), 1);
                assert_eq!(stream.completed[0].completion_token, "original-token");
            } else {
                stream.abandoned_once();
            }
            assert_eq!(stream.resets, 1);
            assert!(
                stream
                    .logs
                    .iter()
                    .any(|(message, _)| message.contains("uncertain outcome"))
            );
            assert!(stream.logged(&e));
        }
    }
}

#[tokio::test]
async fn primary_cancellation_survives_abandon_and_reset_failures() {
    for secondary in [
        ordinary("secondary"),
        Exception::signal(Signal::Cancel, "secondary"),
    ] {
        let mut stream = Stream {
            rejection: Some(secondary),
            reset_error: Some(unexpected("reset failure")),
            ..Default::default()
        };
        let primary = Exception::signal(Signal::Cancel, "primary");
        original(
            stream.run(Flow::Raise(primary.clone()), None).await,
            &primary,
        );
        stream.abandoned_once();
        assert_eq!(stream.resets, 1);
    }
}

#[tokio::test]
async fn recovery_signals_escape_ordinary_preparation_and_abandonment_errors() {
    for stop in signals() {
        let mut stream = Stream {
            rejection: Some(ordinary("abandonment failed")),
            reset_error: Some(stop.clone()),
            ..Default::default()
        };
        original(
            stream
                .send(delivery(false), |_, _| Err(ordinary("preparation").into()))
                .await,
            &stop,
        );
        stream.abandoned_once();
        assert_eq!(stream.resets, 1);
    }
    let stop = Exception::signal(Signal::Exit, "stop during recovery");
    let mut stream = Stream {
        rejection: Some(stop.clone()),
        ..Default::default()
    };
    original(
        stream
            .send(delivery(false), |_, _| Err(ordinary("preparation").into()))
            .await,
        &stop,
    );
    stream.abandoned_once();
    assert_eq!(stream.resets, 1);
}

#[test]
fn public_properties_only_receive_ordinary_exceptions() {
    let details =
        unexpected("unexpected").details_with(|_| panic!("base exception reached provider"));
    assert_eq!(details.error_type, "example.TeardownExit");
    assert_eq!(details.error_message, "unexpected");
    let details = ordinary("bad input").details_with(|_| Ok(json!({"field":"input"})));
    assert_eq!(details.to_json_properties(), Some(json!({"field":"input"})));
}

#[tokio::test]
async fn cleanup_cannot_override_pending_cancellation() {
    let mut stream = Stream::default();
    let stop = Exception::signal(Signal::Cancel, "original cancellation");
    original(
        stream
            .run(
                Flow::CancelAfterWait(stop.clone()),
                Some(unexpected("secondary cleanup failure")),
            )
            .await,
        &stop,
    );
    stream.abandoned_once();
}

#[tokio::test]
async fn teardown_after_an_empty_wait_uses_the_first_available_id() {
    let mut stream = Stream::default();
    stream
        .run(Flow::Wait, Some(unexpected("unexpected")))
        .await
        .unwrap();
    assert_eq!(stream.failure().error_type, "example.TeardownExit");
    assert_eq!(stream.response().actions[0].id, 0);
    let mut cancelled = Stream::default();
    cancelled
        .run(
            Flow::Wait,
            Some(Exception::signal(Signal::Cancel, "cancel")),
        )
        .await
        .unwrap();
    assert!(cancelled.response().actions.is_empty());
}

#[tokio::test]
async fn changed_schedule_fails_once_even_when_teardown_also_fails() {
    let mut stream = Stream::default();
    let mut item = delivery(false);
    let Some(Request::OrchestratorRequest(request)) = &mut item.request else {
        unreachable!()
    };
    request.new_events.push(wire::HistoryEvent {
        event_id: 1,
        event_type: Some(Event::TaskScheduled(wire::TaskScheduledEvent {
            name: "wrong".into(),
            ..Default::default()
        })),
        ..Default::default()
    });
    stream
        .send(item, |request, log| {
            replay(
                &Flow::Schedule,
                request,
                || Err(unexpected("secondary cleanup failure").into()),
                log,
            )
            .map(Some)
        })
        .await
        .unwrap();
    let details = stream.failure_with_status(Some(r#""waiting""#));
    assert_eq!(details.error_type, "durabletask.task.NonDeterminismError");
    assert!(details.error_message.contains("wrong"));
    assert!(!details.error_message.contains("secondary cleanup failure"));
}

#[tokio::test]
async fn cleanup_signals_keep_the_prepared_decision_or_original_cancellation() {
    for signal in [Signal::Cancel, Signal::Close] {
        let cleanup = Exception::signal(signal, "cleanup");
        let mut prepared = Stream::default();
        prepared
            .run(Flow::Schedule, Some(cleanup.clone()))
            .await
            .unwrap();
        let response = prepared.response();
        assert_eq!(response.custom_status.as_deref(), Some(r#""waiting""#));
        assert!(
            matches!(response.actions.as_slice(),[wire::OrchestratorAction{orchestrator_action_type:Some(Action::ScheduleTask(task)),..}] if task.name=="work")
        );
        assert!(prepared.logged(&cleanup));

        let primary = Exception::signal(Signal::Cancel, "cancelled before cleanup");
        let mut cancelled = Stream::default();
        original(
            cancelled
                .run(
                    Flow::CancelAfterWait(primary.clone()),
                    Some(cleanup.clone()),
                )
                .await,
            &primary,
        );
        cancelled.abandoned_once();
        assert_eq!(cancelled.resets, 0);
        assert!(cancelled.logged(&cleanup));
    }
}

#[test]
fn interrupted_episode_skips_snapshot_and_releases_its_resource() {
    use durabletask::python_runtime::replay_episode;
    for signal in [Signal::Cancel, Signal::Close] {
        let Some(Request::OrchestratorRequest(request)) = delivery(false).request else {
            unreachable!()
        };
        let primary = Exception::signal(signal, "interrupted");
        let secondary = Exception::signal(Signal::Interrupt, "cleanup interrupted");
        let (sender, mut receiver) = tokio::sync::oneshot::channel();
        let mut logged = false;
        let result = replay_episode(
            &Flow::CancelAfterWait(primary.clone()),
            request,
            async { Ok(sender) },
            |_| panic!("a cancelled turn has no response to publish"),
            async |resource| {
                resource.send(()).unwrap();
                Err(secondary.clone().into())
            },
            |_, error| {
                logged |= error
                    .downcast_ref::<Exception>()
                    .is_some_and(|e| e.same(&secondary));
            },
        );
        original(result.map(drop), &primary);
        receiver.try_recv().unwrap();
        assert!(logged);
    }
}
