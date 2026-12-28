// Behavioral ports of Microsoft durabletask-go/exporthistory/{entity,errors}_test.go.
use super::*;
use durabletask::export_client::entity::{register, valid_transition};
use durabletask::export_models::ExportJobStatus::*;

const VALIDATION: &str = "ExportJobClientValidationException";
const TRANSITION: &str = "ExportJobInvalidTransitionException";

#[test]
fn lifecycle_rejects_wrong_targets_and_non_mutating_operations() {
    for from in [Pending, Active, Failed, Completed] {
        for to in [Pending, Active, Failed, Completed] {
            for op in [
                "Create",
                "MarkAsCompleted",
                "MarkAsFailed",
                "Get",
                "Delete",
                "UnknownOperation",
            ] {
                let allowed = matches!(
                    (op, from, to),
                    ("Create", Pending, Active)
                        | ("Create", Completed, Active)
                        | ("Create", Failed, Active)
                        | ("MarkAsCompleted", Active, Completed)
                        | ("MarkAsFailed", Active, Failed)
                );
                assert_eq!(
                    valid_transition(op, from, to),
                    allowed,
                    "{op} {from:?} -> {to:?}"
                );
            }
        }
    }
}

struct Job {
    registry: EntityRegistry,
    state: Option<String>,
    key: String,
}
fn options() -> Value {
    json!({"JobId":"job-1","Mode":1,"CompletedTimeFrom":"2025-03-01T00:00:00.123456789Z","CompletedTimeTo":"2025-03-02T00:00:00Z","Destination":{"Container":"test-container"}})
}
impl Job {
    fn new() -> Self {
        let mut registry = EntityRegistry::default();
        register(&mut registry).unwrap();
        Self {
            registry,
            state: None,
            key: "job-1".into(),
        }
    }
    fn read(&self) -> Value {
        serde_json::from_str(self.state.as_ref().unwrap()).unwrap()
    }
    fn invoke(&mut self, op: &str, input: Option<&str>) -> EntityBatchResult {
        let mut req = batch(self.state.as_deref(), &[(op, input)]);
        req.instance_id = format!("@exportjob@{}", self.key);
        let r = self.registry.execute(req, "delivery".into()).unwrap();
        let result = EntityBatchResult::decode(r.encode_to_vec().as_slice()).unwrap();
        assert!(result.failure_details.is_none());
        assert_eq!(result.results.len(), 1);
        self.state.clone_from(&result.entity_state);
        result
    }
    fn call(&mut self, op: &str, input: Value) -> EntityBatchResult {
        let r = self.invoke(op, (!input.is_null()).then(|| input.to_string()).as_deref());
        success(&r, 0);
        if !matches!(op.to_ascii_lowercase().as_str(), "create" | "run") {
            assert!(r.actions.is_empty());
        }
        r
    }
    fn reject(&mut self, op: &str, input: Value, kind: &str, message: &str) {
        let before = self.state.clone();
        let r = self.invoke(op, (!input.is_null()).then(|| input.to_string()).as_deref());
        let err = failure(&r, 0);
        assert_eq!(err.error_type, kind);
        assert!(err.error_message.contains(message), "{err:?}");
        assert_eq!(
            err.properties["jobId"].kind,
            Some(Kind::StringValue(self.key.clone()))
        );
        assert_eq!(before, self.state);
        assert!(r.actions.is_empty());
    }
    fn create(&mut self) -> Value {
        let r = self.call("create", options());
        let state = self.read();
        assert_eq!(state["Status"], 1);
        assert_eq!(state["Config"]["Mode"], 1);
        assert_eq!(
            state["Config"]["Destination"]["Container"],
            "test-container"
        );
        assert_eq!(
            state["Config"]["Filter"]["CompletedTimeFrom"],
            "2025-03-01T00:00:00.123456789Z"
        );
        assert_eq!(state["Config"]["Filter"]["RuntimeStatus"], json!([1, 3, 5]));
        assert_eq!(state["Config"]["MaxInstancesPerBatch"], 100);
        assert_eq!(state["Config"]["MaxParallelExports"], 32);
        assert_eq!(
            state["Config"]["Format"],
            json!({"Kind":"Jsonl","SchemaVersion":"1.0"})
        );
        assert!(state["CreatedAt"].is_string() && state["LastModifiedAt"].is_string());
        assert!(state["LastError"].is_null() && state["Checkpoint"].is_null());
        assert_eq!(state["ScannedInstances"], 0);
        assert_eq!(state["ExportedInstances"], 0);
        let token = state["RunToken"].as_str().unwrap();
        assert_eq!(token.len(), 32);
        assert_eq!(
            state["OrchestratorInstanceId"],
            format!("ExportJob-job-1-{token}")
        );
        assert_eq!(r.actions.len(), 1);
        let action = signal(&r, 0);
        assert_eq!(action.name, "Run");
        assert_eq!(action.instance_id, "@exportjob@job-1");
        let input: Value = serde_json::from_str(action.input.as_ref().unwrap()).unwrap();
        assert_eq!(input, json!({"RunToken":token}));
        input
    }
    fn delete(&mut self, expected: &str) {
        let r = self.call("DELETE", Value::Null);
        assert_eq!(success(&r, 0), Some(json!(expected).to_string().as_str()));
        assert!(self.state.is_none());
    }
}

#[test]
fn create_read_run_and_delete_follow_the_persisted_generation() {
    let mut job = Job::new();
    let input = job.create();
    let state = job.read();
    let id = state["OrchestratorInstanceId"].as_str().unwrap();
    let before = job.state.clone();
    let read = job.call("Get", Value::Null);
    assert_eq!(
        serde_json::from_str::<Value>(success(&read, 0).unwrap()).unwrap(),
        state
    );
    assert_eq!(job.state, before);
    job.reject("Create", options(), TRANSITION, "Active");
    for _ in 0..2 {
        let r = job.call("Run", input.clone());
        assert_eq!(r.actions.len(), 1);
        let action = start(&r, 0);
        assert_eq!(action.name, "ExportJobOrchestrator");
        assert_eq!(action.instance_id, id);
        assert_eq!(action.version.as_deref(), Some(""));
        let payload: Value = serde_json::from_str(action.input.as_ref().unwrap()).unwrap();
        assert_eq!(payload["JobEntityId"], "@exportjob@job-1");
        assert_eq!(payload["ProcessedCycles"], 0);
        assert_eq!(payload["RunToken"], input["RunToken"]);
        assert_ne!(payload["ContinuedExecution"], true);
    }
    job.delete(id);
    job.delete("");
    assert!(success(&job.call("Get", Value::Null), 0).is_none());
    assert!(job.state.is_none());
    assert_ne!(job.create(), input);
    let new = job.read();
    assert_ne!(new["OrchestratorInstanceId"], id);
    job.delete(new["OrchestratorInstanceId"].as_str().unwrap());
}

#[test]
fn creation_and_run_validation_leave_no_partial_effects() {
    let mut job = Job::new();
    job.reject(
        "Create",
        Value::Null,
        VALIDATION,
        "creation options are required",
    );
    job.reject(
        "NotAnOperation",
        Value::Null,
        VALIDATION,
        "does not support operation",
    );
    for (field, value, message) in [
        ("JobId", json!("other"), "does not match entity key"),
        (
            "CompletedTimeFrom",
            Value::Null,
            "CompletedTimeFrom is required",
        ),
        (
            "CompletedTimeTo",
            json!("9999-01-01T00:00:00Z"),
            "cannot be in the future",
        ),
        ("Destination", Value::Null, "destination is required"),
        ("Destination", json!({"Container":"bad--name"}), "container"),
        ("RuntimeStatus", json!([1, 0]), "terminal"),
        ("MaxInstancesPerBatch", json!(1001), "1000"),
    ] {
        let mut opts = options();
        opts[field] = value;
        job.reject("Create", opts, VALIDATION, message);
    }
    let input = job.create();
    let mut state = job.read();
    state["OrchestratorInstanceId"] = json!("persisted-generation-id");
    job.state = Some(state.to_string());
    assert_eq!(
        start(&job.call("Run", input.clone()), 0).instance_id,
        "persisted-generation-id"
    );
    state["OrchestratorInstanceId"] = json!("");
    job.state = Some(state.to_string());
    job.reject(
        "Run",
        input.clone(),
        VALIDATION,
        "orchestration instance ID is missing",
    );
    state["Config"] = Value::Null;
    job.state = Some(state.to_string());
    job.reject("Run", input, VALIDATION, "configuration is missing");
}

#[test]
fn stale_and_missing_tokens_cannot_modify_a_recreated_job() {
    let mut job = Job::new();
    let old = job.create();
    let old_id = job.read()["OrchestratorInstanceId"]
        .as_str()
        .unwrap()
        .to_owned();
    job.delete(&old_id);
    for generation in 0..4 {
        let current = if generation == 0 {
            Value::Null
        } else {
            job.create()
        };
        if generation == 3 {
            let mut s = job.read();
            s.as_object_mut().unwrap().remove("RunToken");
            job.state = Some(s.to_string());
        }
        let before = job.state.clone();
        for input in [old.clone(), Value::Null, json!({}), json!({"RunToken":""})] {
            let token = &input["RunToken"];
            let page = json!({"RunToken":token,"ScannedInstances":5,"ExportedInstances":5,
                "Checkpoint":{"LastInstanceKey":"stale-cursor"}});
            let failed = json!({"RunToken":token,"Failures":[{"InstanceId":"i1","Reason":"boom"}]});
            for (op, payload) in [
                ("Run", input.clone()),
                ("MarkAsCompleted", input.clone()),
                ("MarkAsFailed", input.clone()),
                ("CommitCheckpoint", page),
                ("CommitCheckpoint", failed),
            ] {
                assert!(job.call(op, payload).actions.is_empty());
                assert_eq!(job.state, before);
            }
        }
        if generation == 1 {
            assert_ne!(current, old);
            assert_eq!(job.call("Run", current.clone()).actions.len(), 1);
            job.call("CommitCheckpoint",json!({"RunToken":current["RunToken"],"ScannedInstances":2,"ExportedInstances":2,"Checkpoint":{"LastInstanceKey":"fresh-cursor"}}));
            assert_eq!(job.read()["ScannedInstances"], 2);
            assert_eq!(job.read()["Checkpoint"]["LastInstanceKey"], "fresh-cursor");
            job.call("MARKASCOMPLETED", current);
            assert_eq!(job.read()["Status"], 3);
        } else if generation == 2 {
            job.call(
                "MarkAsFailed",
                json!({"RunToken":current["RunToken"],"Error":"fresh boom"}),
            );
            assert_eq!(job.read()["Status"], 2);
            assert_eq!(job.read()["LastError"], "fresh boom");
        }
    }
}

#[test]
fn checkpoint_progress_survives_retry_but_resets_on_recreation() {
    let mut job = Job::new();
    let run = job.create();
    let token = &run["RunToken"];
    let created = job.read()["CreatedAt"].clone();
    for (scanned, exported, cursor, total, successes) in [
        (100, 95, "last-key", 100, 95),
        (10, 10, "next-key", 110, 105),
    ] {
        job.call("CommitCheckpoint",json!({"RunToken":token,"ScannedInstances":scanned,"ExportedInstances":exported,"Checkpoint":{"LastInstanceKey":cursor}}));
        job.call("CommitCheckpoint", run.clone());
        let state = job.read();
        assert_eq!(state["ScannedInstances"], total);
        assert_eq!(state["ExportedInstances"], successes);
        assert_eq!(state["Checkpoint"]["LastInstanceKey"], cursor);
        assert!(state["LastCheckpointTime"].is_string());
        assert_eq!(state["Status"], 1);
    }
    for (input, msg) in [
        (
            json!({"RunToken":token,"ScannedInstances":-1}),
            "must not be negative",
        ),
        (
            json!({"RunToken":token,"ScannedInstances":2,"ExportedInstances":i64::MAX}),
            "overflow",
        ),
        (
            json!({"RunToken":token,"ScannedInstances":1,"Checkpoint":{"LastInstanceKey":"cursor"},"Failures":[{"InstanceId":"i","Reason":"r"}]}),
            "cannot be committed together",
        ),
    ] {
        job.reject("CommitCheckpoint", input, VALIDATION, msg);
    }
    let failures: Vec<_> = (1..=25)
        .map(|i| json!({"InstanceId":format!("instance-{i}"),"Reason":format!("error{i}")}))
        .collect();
    job.call(
        "CommitCheckpoint",
        json!({"RunToken":token,"Failures":failures}),
    );
    let failed = job.read();
    assert_eq!(failed["Status"], 2);
    let error = failed["LastError"].as_str().unwrap();
    for expected in [
        "Batch export failed after retries",
        "InstanceId: instance-1, Reason: error1",
        "InstanceId: instance-2, Reason: error2",
        "and 15 more failures",
    ] {
        assert!(error.contains(expected));
    }
    assert_eq!(error.matches("InstanceId: ").count(), 10);
    assert_eq!(failed["Checkpoint"]["LastInstanceKey"], "next-key");
    job.reject("MarkAsCompleted", run.clone(), TRANSITION, "Failed");
    let next = job.create();
    assert_ne!(next, run);
    assert_eq!(job.read()["CreatedAt"], created);
    job.call("MarkAsCompleted", next.clone());
    assert_eq!(job.read()["Status"], 3);
    assert!(job.read()["LastError"].is_null());
    job.reject("MarkAsFailed", next.clone(), TRANSITION, "Completed");
    job.reject("Run", next, VALIDATION, "must be in Active status");
    let last = job.create();
    job.call("MarkAsFailed", last);
    assert_eq!(job.read()["Status"], 2);
    assert!(job.read()["LastError"].is_null());
}

#[test]
fn invalid_mutation_payloads_cannot_partially_commit() {
    let mut job = Job::new();
    let run = job.create();
    let before = job.state.clone();
    for (op, bad) in [
        ("Run", r#""RunToken":42"#),
        ("CommitCheckpoint", r#""ScannedInstances":"bad""#),
        ("MarkAsCompleted", r#""RunToken":42"#),
        ("MarkAsFailed", r#""Error":42"#),
    ] {
        let payload = format!(r#"{{"RunToken":{},{bad}}}"#, run["RunToken"]);
        let r = job.invoke(op, Some(&payload));
        assert_eq!(failure(&r, 0).error_type, VALIDATION);
        assert_eq!(job.state, before);
        assert!(r.actions.is_empty());
    }
}

#[test]
fn corrupt_state_never_authorizes_cleanup_of_another_generation() {
    let mut job = Job::new();
    job.state = Some("not json".into());
    let read = job.invoke("Get", None);
    assert!(
        failure(&read, 0)
            .error_message
            .contains("failed to deserialize export job state")
    );
    job.delete("");
    let token = uuid::Uuid::new_v4().simple().to_string();
    let valid = format!("ExportJob-job-1-{token}");
    for (key, run, id, expected) in [
        ("job-1", Some(token.clone()), valid.clone(), valid.as_str()),
        (
            "job-1",
            Some(token.clone()),
            "customer-orchestration".into(),
            "",
        ),
        (
            "job-1",
            Some(token.clone()),
            format!("ExportJob-job-2-{token}"),
            "",
        ),
        ("job-1", None, "ExportJob-job-1-".into(), ""),
        (
            "job-1",
            Some("token".into()),
            "ExportJob-job-1-token".into(),
            "",
        ),
        (
            "sales",
            Some(format!("west-{token}")),
            format!("ExportJob-sales-west-{token}"),
            "",
        ),
    ] {
        job.key = key.into();
        job.state =
            Some(json!({"Status":"bogus","RunToken":run,"OrchestratorInstanceId":id}).to_string());
        failure(&job.invoke("Get", None), 0);
        job.delete(expected);
    }
}
