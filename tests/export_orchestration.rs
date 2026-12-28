//! Scripted scheduler histories for the Go export system orchestrations.
use durabletask::{
    export_client::{
        ExportError,
        orchestration::{list_terminal_instances, replay_turn},
    },
    wire::{
        history_event::EventType as Event, orchestrator_action::OrchestratorActionType as Action,
        send_entity_message_action::EntityMessageType as Message, *,
    },
};
use prost_types::Timestamp;
use serde_json::{Value, json};

const JOB: &str = "@exportjob@job-1";
const LIST: &str = "ListTerminalInstancesActivity";
const WRITE: &str = "ExportInstanceHistoryActivity";
const START: i64 = 1_704_067_200;

fn record(id: i32, clock: i64, event: Event) -> HistoryEvent {
    HistoryEvent {
        event_id: id,
        timestamp: Some(Timestamp {
            seconds: clock,
            nanos: 0,
        }),
        event_type: Some(event),
    }
}

fn raw(input: &Option<String>) -> Value {
    serde_json::from_str(input.as_deref().unwrap_or("null")).unwrap()
}

fn problem(message: &str) -> TaskFailureDetails {
    TaskFailureDetails {
        error_type: "ExportJobInvalidTransitionException".into(),
        error_message: message.into(),
        properties: [("jobId".into(), "job-1".into())].into(),
        ..Default::default()
    }
}

fn active(mode: i32, key: &str) -> Value {
    let mut v = json!({
        "Status":1,"RunToken":"run-a",
        "Config":{"Mode":mode,"MaxParallelExports":3,"MaxInstancesPerBatch":100,
            "Destination":{"Container":"test-container","Prefix":"run/"},
            "Format":{"Kind":"Jsonl","SchemaVersion":"1.0"},
            "Filter":{"CompletedTimeFrom":"2024-01-01T00:00:00Z","RuntimeStatus":[1,3,5]}}
    });
    if mode == 1 {
        v["Config"]["Filter"]["CompletedTimeTo"] = "2024-01-02T00:00:00Z".into();
    }
    if !key.is_empty() {
        v["Checkpoint"] = json!({"LastInstanceKey":key});
    }
    v
}

fn page(ids: &[&str], next: &str) -> Value {
    let mut v = json!({"InstanceIds":ids});
    if !next.is_empty() {
        v["NextCheckpoint"] = json!({"LastInstanceKey":next});
    }
    v
}

struct Hub {
    request: OrchestratorRequest,
    now: i64,
}

impl Hub {
    fn start(name: &str, input: Value) -> Self {
        let request = OrchestratorRequest {
            instance_id: "ExportJob-job-1-run-a".into(),
            execution_id: Some("exec".into()),
            entity_parameters: Some(OrchestratorEntityParameters {
                entity_message_reorder_window: Some(Default::default()),
            }),
            new_events: vec![
                record(-1, START, Event::OrchestratorStarted(Default::default())),
                record(
                    -1,
                    START,
                    Event::ExecutionStarted(ExecutionStartedEvent {
                        name: name.into(),
                        input: Some(input.to_string()),
                        ..Default::default()
                    }),
                ),
            ],
            ..Default::default()
        };
        Self {
            request,
            now: START,
        }
    }

    fn run() -> Self {
        Self::start(
            "ExportJobOrchestrator",
            json!({"JobEntityId":JOB,"RunToken":"run-a"}),
        )
    }

    fn op(input: Value) -> Self {
        Self::start("ExecuteExportJobOperationOrchestrator", input)
    }

    fn send(&mut self, event: Event) {
        self.request.new_events.push(record(
            -1,
            self.now,
            Event::OrchestratorStarted(Default::default()),
        ));
        self.request.new_events.push(record(-1, self.now, event));
    }

    // Replay from scratch. Persist only the scheduler's accepted actions.
    fn turn(&mut self) -> Vec<OrchestratorAction> {
        let response = replay_turn(&self.request, "receipt".into()).unwrap();
        assert_eq!(response.completion_token, "receipt");
        self.request
            .past_events
            .append(&mut self.request.new_events);
        for a in &response.actions {
            let event = match a.orchestrator_action_type.as_ref().unwrap() {
                Action::SendEntityMessage(m) => {
                    let Message::EntityOperationCalled(call) =
                        m.entity_message_type.as_ref().unwrap()
                    else {
                        panic!("expected a call")
                    };
                    assert_eq!(call.target_instance_id.as_deref(), Some(JOB));
                    let mut marker = call.clone();
                    marker.parent_instance_id = None;
                    marker.parent_execution_id = None;
                    // Another SDK can write another JSON text for the same input.
                    marker.input = call
                        .input
                        .as_ref()
                        .map(|_| format!("{:#}", raw(&call.input)));
                    Event::EntityOperationCalled(marker)
                }
                Action::ScheduleTask(task) => {
                    assert!(task.version.as_deref().unwrap_or_default().is_empty());
                    Event::TaskScheduled(TaskScheduledEvent {
                        name: task.name.clone(),
                        input: task.input.clone(),
                        version: task.version.clone(),
                        ..Default::default()
                    })
                }
                Action::CreateTimer(timer) => Event::TimerCreated(TimerCreatedEvent {
                    fire_at: timer.fire_at,
                }),
                Action::CompleteOrchestration(_) => continue,
                _ => panic!("unexpected action"),
            };
            self.request.past_events.push(record(a.id, self.now, event));
        }
        response.actions
    }

    fn one(&mut self) -> OrchestratorAction {
        let mut actions = self.turn();
        assert_eq!(actions.len(), 1);
        actions.pop().unwrap()
    }

    fn call(&mut self, op: &str) -> EntityOperationCalledEvent {
        let Some(Action::SendEntityMessage(m)) = self.one().orchestrator_action_type else {
            panic!("expected {op}")
        };
        let Some(Message::EntityOperationCalled(call)) = m.entity_message_type else {
            panic!("expected call")
        };
        assert_eq!(call.operation, op);
        call
    }

    fn answer(&mut self, request_id: String, value: Value) {
        self.send(Event::EntityOperationCompleted(
            EntityOperationCompletedEvent {
                request_id,
                output: (!value.is_null()).then(|| value.to_string()),
            },
        ));
    }

    fn entity(&mut self, op: &str, output: Value) -> Value {
        let call = self.call(op);
        self.answer(call.request_id, output);
        raw(&call.input)
    }

    fn reject(&mut self, op: &str, message: &str) -> Value {
        let call = self.call(op);
        self.send(Event::EntityOperationFailed(EntityOperationFailedEvent {
            request_id: call.request_id,
            failure_details: Some(problem(message)),
        }));
        raw(&call.input)
    }

    fn success(&mut self, id: i32, value: Value) {
        self.send(Event::TaskCompleted(TaskCompletedEvent {
            task_scheduled_id: id,
            result: Some(value.to_string()),
        }));
    }

    fn fail(&mut self, id: i32, permanent: bool) {
        self.send(Event::TaskFailed(TaskFailedEvent {
            task_scheduled_id: id,
            failure_details: Some(TaskFailureDetails {
                is_non_retriable: permanent,
                ..problem("activity unavailable")
            }),
        }));
    }

    fn list(&mut self, output: Value) -> Value {
        let a = self.one();
        let input = task(&a, LIST);
        self.success(a.id, output);
        input
    }

    fn writes(&mut self, expected: &[&str]) -> Vec<i32> {
        let calls = self.turn();
        assert_eq!(calls.len(), expected.len());
        calls
            .iter()
            .zip(expected)
            .map(|(a, id)| {
                let input = task(a, WRITE);
                assert_eq!(input["InstanceId"], *id);
                assert_eq!(
                    input["Destination"],
                    json!({"Container":"test-container","Prefix":"run/"})
                );
                assert_eq!(
                    input["Format"],
                    json!({"Kind":"Jsonl","SchemaVersion":"1.0"})
                );
                a.id
            })
            .collect()
    }

    fn fire(&mut self, seconds: i64) {
        let a = self.one();
        let Some(Action::CreateTimer(t)) = a.orchestrator_action_type else {
            panic!("expected timer")
        };
        self.now += seconds;
        assert_eq!(
            t.fire_at,
            Some(Timestamp {
                seconds: self.now,
                nanos: 0
            })
        );
        self.send(Event::TimerFired(TimerFiredEvent {
            timer_id: a.id,
            fire_at: t.fire_at,
        }));
    }

    fn end(&mut self, status: OrchestrationStatus) -> CompleteOrchestrationAction {
        let Some(Action::CompleteOrchestration(end)) = self.one().orchestrator_action_type else {
            panic!("expected end")
        };
        assert_eq!(end.orchestration_status, i32::from(status));
        end
    }
}

fn task(a: &OrchestratorAction, name: &str) -> Value {
    let Some(Action::ScheduleTask(task)) = &a.orchestrator_action_type else {
        panic!("expected {name}")
    };
    assert_eq!(task.name, name);
    raw(&task.input)
}

#[test]
fn successful_page_resumes_only_from_persisted_cursor_then_completes() {
    let mut h = Hub::run();
    h.entity("Get", active(1, ""));
    let query = h.list(page(&["a", "b"], "cursor-1"));
    assert_eq!(query["MaxInstancesPerBatch"], 100);
    assert_eq!(query["RuntimeStatus"], json!([1, 3, 5]));
    assert!(query.get("LastInstanceKey").is_none());
    let ids = h.writes(&["a", "b"]);
    h.success(ids[1], json!({"Success":true,"InstanceId":"b"}));
    assert!(h.turn().is_empty());
    h.success(ids[0], json!({"Success":true}));
    let commit = h.call("CommitCheckpoint");
    assert_eq!(
        raw(&commit.input),
        json!({"RunToken":"run-a","ScannedInstances":2,"ExportedInstances":2,
        "Checkpoint":{"LastInstanceKey":"cursor-1"}})
    );
    assert!(h.turn().is_empty());
    h.answer(commit.request_id, Value::Null);
    h.entity("Get", active(1, "cursor-1"));
    assert_eq!(h.list(page(&[], ""))["LastInstanceKey"], "cursor-1");
    assert_eq!(
        h.entity("MarkAsCompleted", Value::Null),
        json!({"RunToken":"run-a"})
    );
    h.end(OrchestrationStatus::Completed);
}

#[test]
fn final_page_preserves_backend_cursor_and_obeys_mode() {
    for mode in [1, 2] {
        let mut h = Hub::run();
        h.entity("Get", active(mode, "opaque"));
        h.list(page(&["a"], ""));
        let id = h.writes(&["a"])[0];
        h.success(id, json!({"Success":true}));
        assert_eq!(
            h.entity("CommitCheckpoint", Value::Null),
            json!({"ScannedInstances":1,"ExportedInstances":1,"RunToken":"run-a"})
        );
        if mode == 1 {
            h.entity("MarkAsCompleted", Value::Null);
            h.end(OrchestrationStatus::Completed);
        } else {
            h.fire(60);
            h.entity("Get", active(mode, "opaque"));
            assert_eq!(h.list(page(&[], ""))["LastInstanceKey"], "opaque");
            h.fire(60);
        }
    }
}

#[test]
fn empty_intermediate_pages_advance_immediately_in_both_modes() {
    for mode in [1, 2] {
        let mut h = Hub::run();
        h.entity("Get", active(mode, "cursor-1"));
        assert_eq!(h.list(page(&[], "cursor-2"))["LastInstanceKey"], "cursor-1");
        assert_eq!(
            h.entity("CommitCheckpoint", Value::Null),
            json!({
                "RunToken":"run-a","ScannedInstances":0,"ExportedInstances":0,"Checkpoint":{"LastInstanceKey":"cursor-2"}
            })
        );
        h.entity("Get", active(mode, "cursor-2"));
        assert_eq!(h.list(page(&[], ""))["LastInstanceKey"], "cursor-2");
    }
}

#[test]
fn five_idle_cycles_roll_over_unversioned_and_reread_the_job() {
    let mut h = Hub::run();
    for _ in 0..5 {
        h.entity("Get", active(2, ""));
        h.list(page(&[], ""));
        h.fire(60);
    }
    let end = h.end(OrchestrationStatus::ContinuedAsNew);
    assert_eq!(end.new_version.as_deref(), Some(""));
    let input = raw(&end.result);
    assert_eq!(
        input,
        json!({"JobEntityId":JOB,"RunToken":"run-a","ProcessedCycles":0,"ContinuedExecution":true})
    );
    let mut resumed = Hub::start("ExportJobOrchestrator", input.clone());
    resumed.entity("Get", active(2, "durable-cursor"));
    assert_eq!(
        resumed.list(page(&[], ""))["LastInstanceKey"],
        "durable-cursor"
    );
    let mut deleted = Hub::start("ExportJobOrchestrator", input);
    deleted.entity("Get", Value::Null);
    deleted.end(OrchestrationStatus::Completed);
}

#[test]
fn a_replaced_inactive_or_unfenced_job_stops_before_listing() {
    for (token, state_token, status) in [
        ("run-a", "run-b", 1),
        ("", "", 1),
        ("run-a", "", 1),
        ("", "run-a", 1),
        ("run-a", "run-a", 2),
        ("run-a", "run-a", 3),
    ] {
        let mut input = json!({"JobEntityId":JOB});
        if !token.is_empty() {
            input["RunToken"] = token.into();
        }
        let mut state = active(1, "");
        state["Status"] = status.into();
        if state_token.is_empty() {
            state.as_object_mut().unwrap().remove("RunToken");
        } else {
            state["RunToken"] = state_token.into();
        }
        let mut h = Hub::start("ExportJobOrchestrator", input);
        h.entity("Get", state);
        h.end(OrchestrationStatus::Completed);
    }
    let mut h = Hub::run();
    h.entity("Get", active(1, ""));
    h.list(page(&[], "next"));
    h.entity("CommitCheckpoint", Value::Null);
    h.entity("Get", Value::Null);
    h.end(OrchestrationStatus::Completed);
}

#[test]
fn reporting_a_missing_job_is_fenced_and_preserves_the_original_error() {
    for reject in [true, false] {
        let mut h = Hub::run();
        h.entity("Get", Value::Null);
        let mark = if reject {
            h.reject("MarkAsFailed", "already failed")
        } else {
            h.entity("MarkAsFailed", Value::Null)
        };
        assert_eq!(mark["RunToken"], "run-a");
        let reason = mark["Error"].as_str().unwrap();
        assert!(reason.contains("not found or has no configuration"));
        let failure = h.end(OrchestrationStatus::Failed).failure_details.unwrap();
        assert_eq!(failure.error_message, reason);
    }
}

#[test]
fn a_rejected_commit_stops_before_the_next_page() {
    let mut h = Hub::run();
    h.entity("Get", active(1, ""));
    h.list(page(&[], "new"));
    h.reject("CommitCheckpoint", "stale generation");
    let mark = h.reject("MarkAsFailed", "already failed");
    assert_eq!(mark["RunToken"], "run-a");
    assert_eq!(
        h.end(OrchestrationStatus::Failed).failure_details.unwrap(),
        problem("stale generation")
    );
}

#[test]
fn list_retries_on_durable_deadlines_and_exhaustion_marks_failure() {
    for recover in [true, false] {
        let mut h = Hub::run();
        h.entity("Get", active(1, "a"));
        let first = h.one();
        let query = task(&first, LIST);
        h.fail(first.id, false);
        h.fire(15);
        let second = h.one();
        assert_eq!(task(&second, LIST), query);
        if recover {
            h.success(second.id, page(&[], ""));
            h.entity("MarkAsCompleted", Value::Null);
            h.end(OrchestrationStatus::Completed);
        } else {
            h.fail(second.id, false);
            h.fire(30);
            let third = h.one();
            assert_eq!(task(&third, LIST), query);
            h.fail(third.id, false);
            assert_eq!(
                h.entity("MarkAsFailed", Value::Null)["Error"],
                "activity unavailable"
            );
            h.end(OrchestrationStatus::Failed);
        }
    }
}

#[test]
fn each_window_finishes_before_more_work_and_skips_do_not_count_as_exports() {
    let mut h = Hub::run();
    h.entity("Get", active(1, ""));
    h.list(page(&["a", "b", "c", "d", "e"], "next"));
    let ids = h.writes(&["a", "b", "c"]);
    h.success(ids[2], json!({"Success":true}));
    h.success(ids[0], json!({"Success":true}));
    assert!(h.turn().is_empty());
    h.success(ids[1], json!({"Success":true}));
    for id in h.writes(&["d", "e"]) {
        h.success(id, json!({"Success":true}));
    }
    assert_eq!(
        h.entity("CommitCheckpoint", Value::Null)["ExportedInstances"],
        5
    );
    h.entity("Get", active(1, "next"));
    h.list(page(&["f", "g"], "last"));
    let ids = h.writes(&["f", "g"]);
    h.success(ids[0], json!({"Success":true}));
    h.success(ids[1], json!({"Success":true,"SkipReason":"purged"}));
    assert_eq!(
        h.entity("CommitCheckpoint", Value::Null),
        json!({
            "ScannedInstances":2,"ExportedInstances":1,"Checkpoint":{"LastInstanceKey":"last"},"RunToken":"run-a"
        })
    );
}

#[test]
fn page_retry_retains_success_and_handles_permanent_and_transient_activity_errors() {
    for failure in ["returned", "permanent", "transient"] {
        let mut h = Hub::run();
        h.entity("Get", active(1, ""));
        h.list(page(&["A", "B"], "cursor-1"));
        let ids = h.writes(&["A", "B"]);
        h.success(ids[0], json!({"Success":true,"InstanceId":"A"}));
        match failure {
            "returned" => h.success(
                ids[1],
                json!({"InstanceId":"B","Success":false,"Error":"denied"}),
            ),
            "permanent" => h.fail(ids[1], true),
            _ => {
                h.fail(ids[1], false);
                for delay in [15, 30] {
                    h.fire(delay);
                    let id = h.writes(&["B"])[0];
                    h.fail(id, false);
                }
            }
        }
        h.fire(60);
        let id = h.writes(&["B"])[0];
        h.success(id, json!({"Success":true}));
        assert_eq!(
            h.entity("CommitCheckpoint", Value::Null),
            json!({
                "ScannedInstances":2,"ExportedInstances":2,"Checkpoint":{"LastInstanceKey":"cursor-1"},"RunToken":"run-a"
            })
        );
    }
}

#[test]
fn exhausted_page_commits_only_failures_in_input_order() {
    for multiple in [false, true] {
        let mut h = Hub::run();
        h.entity("Get", active(1, "previous"));
        h.list(page(&["i1", "i2"], "next"));
        for round in 1..=3 {
            let names: &[&str] = if round == 1 || multiple {
                &["i1", "i2"]
            } else {
                &["i2"]
            };
            let ids = h.writes(names);
            for (&id, &name) in ids.iter().zip(names).rev() {
                let ok = name == "i1" && !multiple;
                h.success(
                    id,
                    json!({"Success":ok,"InstanceId":name,"Error":"upload rejected"}),
                );
            }
            if round < 3 {
                h.fire(round * 60);
            }
        }
        let commit = h.entity("CommitCheckpoint", Value::Null);
        assert!(commit.get("Checkpoint").is_none());
        assert_eq!(commit["ScannedInstances"], 0);
        assert_eq!(commit["ExportedInstances"], 0);
        let failures = commit["Failures"].as_array().unwrap();
        assert_eq!(failures.len(), if multiple { 2 } else { 1 });
        if multiple {
            assert_eq!(failures[0]["InstanceId"], "i1");
        }
        assert_eq!(
            failures.last().unwrap(),
            &json!({"InstanceId":"i2","Reason":"upload rejected",
            "AttemptCount":3,"LastAttempt":"2024-01-01T00:03:00Z"})
        );
        let mark = h.reject("MarkAsFailed", "already failed");
        let err = h.end(OrchestrationStatus::Failed).failure_details.unwrap();
        assert!(
            err.error_message
                .contains("batch export failed after 3 retry attempts")
        );
        assert!(
            err.error_message
                .contains("InstanceId: i2, Reason: upload rejected")
        );
        assert_eq!(mark["Error"], err.error_message);
    }
}

#[test]
fn operation_forwards_optional_payload_and_typed_results_or_failure() {
    let mut h = Hub::op(
        json!({"EntityId":JOB,"OperationName":"Create","Input":{"JobId":"job-1","Mode":1}}),
    );
    assert_eq!(
        h.entity("Create", json!({"Status":1})),
        json!({"JobId":"job-1","Mode":1})
    );
    assert_eq!(
        raw(&h.end(OrchestrationStatus::Completed).result),
        json!({"Status":1})
    );
    let mut h = Hub::op(json!({"EntityId":JOB,"OperationName":"Get"}));
    let get = h.call("Get");
    assert!(get.input.is_none());
    h.answer(get.request_id, Value::Null);
    h.end(OrchestrationStatus::Completed);
    for op in ["Delete", "dElEtE"] {
        for result in ["", "ExportJob-job-1-run-a"] {
            let mut h = Hub::op(json!({"EntityId":JOB,"OperationName":op}));
            h.entity(op, json!(result));
            assert_eq!(raw(&h.end(OrchestrationStatus::Completed).result), result);
        }
    }
    let mut h = Hub::op(json!({"EntityId":JOB,"OperationName":"Create"}));
    h.reject("Create", "cannot recreate an active job");
    assert_eq!(
        h.end(OrchestrationStatus::Failed).failure_details.unwrap(),
        problem("cannot recreate an active job")
    );
    let mut h = Hub::op(json!({"EntityId":JOB}));
    let failure = h.end(OrchestrationStatus::Failed).failure_details.unwrap();
    assert_eq!(failure.error_type, "ExportJobClientValidationException");
    assert_eq!(
        failure.properties["jobId"],
        prost_types::Value::from("job-1")
    );
}

#[test]
fn suspended_jobs_hold_their_work_and_termination_always_settles() {
    let raised = || {
        Event::EventRaised(EventRaisedEvent {
            name: "unrelated".into(),
            input: None,
        })
    };
    let kill = || {
        Event::ExecutionTerminated(ExecutionTerminatedEvent {
            input: Some(r#""deleted""#.into()),
            recurse: true,
        })
    };
    let mut h = Hub::run();
    let get = h.call("Get");
    // No workflow in the job waits for an external event.
    h.send(raised());
    h.send(Event::ExecutionSuspended(Default::default()));
    h.send(Event::ExecutionSuspended(Default::default()));
    h.answer(get.request_id, active(1, ""));
    assert!(h.turn().is_empty());

    let past = h.request.past_events.clone();
    h.send(kill());
    let end = h.one();
    assert_eq!(end.id, 1);
    let Some(Action::CompleteOrchestration(end)) = end.orchestrator_action_type else {
        panic!("expected a terminal decision")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(OrchestrationStatus::Terminated)
    );
    assert_eq!(end.result.as_deref(), Some(r#""deleted""#));

    h.request.past_events = past;
    h.send(Event::ExecutionResumed(Default::default()));
    let list = h.one();
    task(&list, LIST);
    h.success(list.id, page(&["a", "b"], ""));
    let writes = h.writes(&["a", "b"]);
    // A finished export in the same turn does not outrank termination.
    h.success(writes[0], json!({"InstanceId":"a","Success":true}));
    h.success(writes[1], json!({"InstanceId":"b","Success":true}));
    h.send(kill());
    let actions = h.turn();
    let [commit, end] = actions.as_slice() else {
        panic!("expected the uncommitted checkpoint and one terminal decision")
    };
    assert_eq!((commit.id, end.id), (4, 5));
    assert!(matches!(
        end.orchestrator_action_type,
        Some(Action::CompleteOrchestration(_))
    ));
}

#[test]
fn invalid_history_and_foreign_targets_never_produce_progress() {
    let mut h = Hub::run();
    let get = h.call("Get");
    h.answer("unrelated".into(), active(1, ""));
    assert!(replay_turn(&h.request, String::new()).is_err());
    h.request.new_events.clear();
    h.answer(get.request_id, active(1, ""));
    let list = h.one();
    h.success(list.id, page(&["a"], ""));
    let write = h.writes(&["a"])[0];
    h.success(write, json!({"InstanceId":"other","Success":true}));
    assert!(replay_turn(&h.request, String::new()).is_err());
    h.request.new_events.clear();
    h.success(write, json!({"Success":true}));
    h.success(write, json!({"Success":true}));
    assert!(replay_turn(&h.request, String::new()).is_err());
    let mut h = Hub::op(json!({"EntityId":"@foreign@job-1","OperationName":"Delete"}));
    h.end(OrchestrationStatus::Failed);
    let mut h = Hub::run();
    h.request.requires_history_streaming = true;
    assert!(replay_turn(&h.request, String::new()).is_err());
    h.request.requires_history_streaming = false;
    if let Some(Event::ExecutionStarted(start)) = &mut h.request.new_events[1].event_type {
        start.version = Some("v2".into());
    }
    assert!(replay_turn(&h.request, String::new()).is_err());
}

#[tokio::test]
async fn listing_preserves_management_filters_cursor_and_source_failures() -> anyhow::Result<()> {
    let output = list_terminal_instances(json!({
        "CompletedTimeFrom":"2024-01-01T00:00:00.123456789Z","CompletedTimeTo":"2024-01-01T01:00:00Z",
        "RuntimeStatus":[1],"MaxInstancesPerBatch":7,"LastInstanceKey":"cursor"
    }),async |query| {
        assert_eq!(query.runtime_status,[OrchestrationStatus::Completed]);
        assert_eq!(query.page_size,7);
        assert_eq!(query.completed_time_from,Some(Timestamp{seconds:START,nanos:123456789}));
        assert_eq!(query.completed_time_to.unwrap().seconds,START+3600);
        assert_eq!(query.continuation_token.as_deref(),Some("cursor"));
        Ok(ListInstanceIdsResponse{instance_ids:vec!["a".into(),"b".into()],last_instance_key:Some("next".into())})
    }).await?;
    assert_eq!(output, page(&["a", "b"], "next"));
    let output = list_terminal_instances(json!({}), async |query| {
        assert_eq!(
            query.runtime_status,
            [
                OrchestrationStatus::Completed,
                OrchestrationStatus::Failed,
                OrchestrationStatus::Terminated
            ]
        );
        assert_eq!(query.page_size, 100);
        Ok(ListInstanceIdsResponse {
            instance_ids: vec!["a".into()],
            last_instance_key: None,
        })
    })
    .await?;
    assert_eq!(output, page(&["a"], ""));
    let invalid = list_terminal_instances(json!({"RuntimeStatus":[0]}), async |_| {
        panic!("must validate before listing")
    })
    .await
    .unwrap_err();
    assert!(matches!(
        invalid.downcast_ref::<ExportError>(),
        Some(ExportError::Validation { .. })
    ));
    let err = list_terminal_instances(json!({}), async |_| {
        Err(std::io::Error::other("list failed").into())
    })
    .await
    .unwrap_err();
    assert!(err.downcast_ref::<std::io::Error>().is_some());
    let repeated = list_terminal_instances(json!({"LastInstanceKey":"x"}), async |_| {
        Ok(ListInstanceIdsResponse {
            instance_ids: vec![],
            last_instance_key: Some("x".into()),
        })
    })
    .await;
    assert!(repeated.is_err());
    Ok(())
}

#[test]
fn untrusted_pages_and_changed_timer_markers_cannot_advance_the_checkpoint() {
    for output in [
        page(&["a"], "cursor"),
        json!({"InstanceIds":[""]}),
        json!({"NextCheckpoint":{}}),
    ] {
        let mut h = Hub::run();
        h.entity("Get", active(1, "cursor"));
        h.list(output);
        let mark = h.entity("MarkAsFailed", Value::Null);
        assert_eq!(mark["RunToken"], "run-a");
        h.end(OrchestrationStatus::Failed);
    }
    let mut h = Hub::run();
    h.entity("Get", active(2, ""));
    h.list(json!({"InstanceIds":null}));
    h.fire(60);
    // Go ignores another deadline or input text. It refuses another kind or name.
    let expected = replay_turn(&h.request, String::new()).unwrap();
    assert_eq!(expected.actions.len(), 1);
    for record in &mut h.request.past_events {
        match &mut record.event_type {
            Some(Event::TimerCreated(timer)) => timer.fire_at.as_mut().unwrap().seconds += 1,
            Some(Event::TaskScheduled(task)) => task.input = Some("{ }".into()),
            _ => {}
        }
    }
    let actual = replay_turn(&h.request, String::new()).unwrap();
    assert_eq!(actual.actions, expected.actions);
    let position = |request: &OrchestratorRequest| {
        let is_task = |r: &HistoryEvent| matches!(r.event_type, Some(Event::TaskScheduled(_)));
        request.past_events.iter().position(is_task).unwrap()
    };
    for event in [
        Event::TaskScheduled(TaskScheduledEvent {
            name: WRITE.into(),
            ..Default::default()
        }),
        Event::TimerCreated(TimerCreatedEvent::default()),
    ] {
        let mut changed = h.request.clone();
        let at = position(&changed);
        changed.past_events[at].event_type = Some(event);
        assert!(replay_turn(&changed, String::new()).is_err());
    }
}

#[test]
fn first_read_after_rollover_rejects_a_new_generation_and_no_config_fails_on_initial_read() {
    let mut h = Hub::start(
        "ExportJobOrchestrator",
        json!({
            "JobEntityId":JOB,"RunToken":"run-a","ProcessedCycles":5
        }),
    );
    let input = raw(&h.end(OrchestrationStatus::ContinuedAsNew).result);
    let mut resumed = Hub::start("ExportJobOrchestrator", input);
    let mut replacement = active(2, "opaque");
    replacement["RunToken"] = "run-b".into();
    resumed.entity("Get", replacement);
    resumed.end(OrchestrationStatus::Completed);
    let mut h = Hub::run();
    h.entity("Get", json!({"RunToken":"run-a","Status":1}));
    assert!(
        h.entity("MarkAsFailed", Value::Null)["Error"]
            .as_str()
            .unwrap()
            .contains("no configuration")
    );
    h.end(OrchestrationStatus::Failed);
}

#[test]
fn five_instances_respect_three_slots_until_every_peer_finishes() {
    let mut hub = Hub::run();
    hub.entity("Get", active(1, ""));
    hub.list(page(&["i1", "i2", "i3", "i4", "i5"], "next"));
    let first = hub.writes(&["i1", "i2", "i3"]);
    for slot in [1, 2] {
        hub.success(
            first[slot],
            json!({"Success":true,"InstanceId":format!("i{}",slot+1)}),
        );
        assert!(hub.turn().is_empty());
    }
    hub.success(first[0], json!({"Success":true,"InstanceId":"i1"}));
    let last = hub.writes(&["i4", "i5"]);
    hub.success(last[1], json!({"Success":true,"InstanceId":"i5"}));
    assert!(hub.turn().is_empty());
    hub.success(last[0], json!({"Success":true,"InstanceId":"i4"}));
    let committed = hub.entity("CommitCheckpoint", Value::Null);
    assert_eq!(committed["ExportedInstances"], 5);
    assert_eq!(committed["Checkpoint"]["LastInstanceKey"], "next");
}
