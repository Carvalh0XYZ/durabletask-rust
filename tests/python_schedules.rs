//! Python schedule operations through SDK entity batches and replay.
use anyhow::Result;
use durabletask::{
    entity_dispatch::EntityRegistry,
    python_schedules::{ScheduleWorker, is_valid_transition, register_schedule_entity_with_clock},
    scheduled_models::{
        ScheduleCreationOptions, ScheduleState,
        ScheduleStatus::{Active, Paused, Uninitialized},
        ScheduleUpdateOptions,
    },
    schedules::ScheduleError,
    wire::{
        self, history_event::EventType as Event, operation_action::OperationActionType as Effect,
        operation_result::ResultType as Outcome,
        orchestrator_action::OrchestratorActionType as Decision,
        send_entity_message_action::EntityMessageType as Message, work_item::Request,
    },
    worker_filters::Settlement,
};
use prost_types::Timestamp;
use serde_json::{Value, json};
use std::time::Duration;

const NOW: Timestamp = Timestamp {
    seconds: 1_735_689_600,
    nanos: 0,
};
const ID: &str = "@schedule@sched-1";

#[test]
fn creation_and_updates_obey_source_and_destination_status() {
    for source in [Uninitialized, Active, Paused] {
        assert!(is_valid_transition("create_schedule", source, Active));
        assert!(!is_valid_transition("create_schedule", source, Paused));
    }
    assert!(is_valid_transition("update_schedule", Active, Active));
    assert!(is_valid_transition("update_schedule", Paused, Paused));
    assert!(!is_valid_transition(
        "update_schedule",
        Uninitialized,
        Uninitialized
    ));
    assert!(!is_valid_transition("update_schedule", Paused, Active));
}

#[test]
fn only_pause_and_resume_cross_active_and_paused_states() {
    assert!(is_valid_transition("pause_schedule", Active, Paused));
    assert!(!is_valid_transition("pause_schedule", Paused, Paused));
    assert!(is_valid_transition("resume_schedule", Paused, Active));
    assert!(!is_valid_transition("resume_schedule", Active, Active));
    assert!(!is_valid_transition("unknown_op", Active, Active));
}

fn options(seconds: f64) -> ScheduleCreationOptions {
    ScheduleCreationOptions::new("sched-1", "my_orch", seconds).unwrap()
}

fn request(
    state: Option<String>,
    operation: &str,
    input: Option<String>,
) -> wire::EntityBatchRequest {
    wire::EntityBatchRequest {
        instance_id: ID.into(),
        entity_state: state,
        operations: vec![wire::OperationRequest {
            operation: operation.into(),
            input,
            request_id: "op".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}
struct Schedule {
    registry: EntityRegistry,
    state: Option<String>,
}
impl Schedule {
    fn new() -> Result<Self> {
        let mut registry = EntityRegistry::default();
        register_schedule_entity_with_clock(&mut registry, |_| NOW)?;
        Ok(Self {
            registry,
            state: None,
        })
    }
    fn read(&self) -> ScheduleState {
        serde_json::from_str(self.state.as_deref().unwrap()).unwrap()
    }
    fn invoke(&mut self, op: &str, input: Value) -> Result<wire::EntityBatchResult> {
        let raw = (!input.is_null()).then(|| input.to_string());
        let mut result = self
            .registry
            .execute(request(self.state.clone(), op, raw), "lease".into())?;
        assert!(result.failure_details.is_none());
        assert_eq!(result.results.len(), 1);
        self.state = result.entity_state.take();
        Ok(result)
    }
    fn apply(&mut self, op: &str, input: Value) -> Result<Vec<Effect>> {
        let result = self.invoke(op, input)?;
        assert!(
            matches!(result.results[0].result_type, Some(Outcome::Success(_))),
            "{:?}",
            result.results
        );
        Ok(result
            .actions
            .into_iter()
            .map(|a| a.operation_action_type.unwrap())
            .collect())
    }
    fn create(&mut self, config: ScheduleCreationOptions) -> Result<Vec<Effect>> {
        self.apply("create_schedule", json!(config))
    }
    fn heartbeat(&mut self) -> Result<Vec<Effect>> {
        let token = self.read().execution_token;
        self.apply("run_schedule", json!(token))
    }
}

fn signal(actions: &[Effect]) -> &wire::SendSignalAction {
    let [Effect::SendSignal(signal)] = actions else {
        panic!("unexpected actions {actions:?}")
    };
    assert_eq!(signal.instance_id, ID);
    signal
}

#[test]
fn upsert_refreshes_the_token_and_old_signals_are_inert() -> Result<()> {
    let mut h = Schedule::new()?;
    let actions = h.create(options(30.0))?;
    let initial = h.read();
    assert_eq!(initial.status, Active);
    assert!(initial.schedule_created_at.is_some());
    let first = signal(&actions);
    assert_eq!(first.name, "run_schedule");
    assert_eq!(
        first.input.as_deref(),
        Some(json!(initial.execution_token).to_string().as_str())
    );
    h.create(options(60.0))?;
    let current = h.read();
    assert_eq!(current.status, Active);
    assert_ne!(current.execution_token, initial.execution_token);
    assert_eq!(current.schedule_created_at, initial.schedule_created_at);
    assert_eq!(
        current.to_description().interval,
        Some(Duration::from_secs(60))
    );
    for token in [initial.execution_token, "stale-token".into()] {
        assert!(h.apply("run_schedule", json!(token))?.is_empty());
        assert_eq!(h.read(), current);
    }
    Ok(())
}

#[test]
fn pause_invalidates_pending_runs_and_resume_restarts_once() -> Result<()> {
    let mut h = Schedule::new()?;
    h.create(options(30.0))?;
    h.heartbeat()?;
    let old = h.read();
    assert!(old.next_run_at.is_some());
    assert!(h.apply("pause_schedule", Value::Null)?.is_empty());
    let paused = h.read();
    assert_eq!(paused.status, Paused);
    assert!(paused.next_run_at.is_none());
    assert!(
        h.apply("run_schedule", json!(old.execution_token))?
            .is_empty()
    );
    let failed = h.invoke("pause_schedule", Value::Null)?;
    assert!(failed.actions.is_empty());
    let Some(Outcome::Failure(failure)) = &failed.results[0].result_type else {
        panic!("second pause succeeded")
    };
    let details = failure.failure_details.clone().unwrap();
    assert_eq!(
        details.error_type,
        "durabletask.scheduled.exceptions.ScheduleInvalidTransitionError"
    );
    let error = ScheduleError::from_failure(
        "sched-1",
        "pause_schedule",
        wire::OrchestrationState {
            failure_details: Some(details),
            ..Default::default()
        },
    );
    assert!(matches!(
        error,
        ScheduleError::InvalidTransition {
            from: Paused,
            to: Paused,
            ..
        }
    ));
    assert_eq!(h.read(), paused);
    let actions = h.apply("resume_schedule", Value::Null)?;
    assert_eq!(h.read().status, Active);
    assert_eq!(signal(&actions).name, "run_schedule");
    Ok(())
}

#[test]
fn changed_intervals_rearm_but_identical_updates_do_not() -> Result<()> {
    let mut h = Schedule::new()?;
    h.create(options(30.0))?;
    h.heartbeat()?;
    let old = h.read();
    let unchanged = ScheduleUpdateOptions {
        orchestration_name: Some("my_orch".into()),
        ..Default::default()
    };
    assert!(h.apply("update_schedule", json!(unchanged))?.is_empty());
    assert_eq!(h.read(), old);
    let patch = ScheduleUpdateOptions {
        interval: Some(120.0.try_into()?),
        ..Default::default()
    };
    let actions = h.apply("update_schedule", json!(patch))?;
    let new = h.read();
    assert_eq!(
        new.to_description().interval,
        Some(Duration::from_secs(120))
    );
    assert_ne!(old.execution_token, new.execution_token);
    assert_eq!(new.next_run_at, None);
    assert_eq!(signal(&actions).name, "run_schedule");
    h.apply("pause_schedule", Value::Null)?;
    assert!(
        h.apply("update_schedule", json!({"interval_seconds":180}))?
            .is_empty()
    );
    assert_eq!(h.read().status, Paused);
    assert_eq!(
        h.read().to_description().interval,
        Some(Duration::from_secs(180))
    );
    Ok(())
}

#[test]
fn late_start_runs_once_and_rearms_at_the_next_boundary() -> Result<()> {
    let mut h = Schedule::new()?;
    let mut config = options(30.0);
    config.start_at = Some("2024-12-31T23:00:00+00:00".parse()?);
    config.start_immediately_if_late = true;
    config.orchestration_input = Some(json!({"name":"hello"}));
    h.create(config)?;
    let actions = h.heartbeat()?;
    let [
        Effect::StartNewOrchestration(start),
        Effect::SendSignal(next),
    ] = actions.as_slice()
    else {
        panic!("unexpected actions {actions:?}")
    };
    assert_eq!(start.name, "my_orch");
    assert_eq!(start.instance_id, "sched-1-2025-01-01T00:00:00+00:00");
    assert_eq!(start.input.as_deref(), Some(r#"{"name":"hello"}"#));
    assert_eq!(
        h.read().last_run_at.unwrap().to_string(),
        "2025-01-01T00:00:00+00:00"
    );
    assert_eq!(next.name, "run_schedule");
    assert_eq!(
        next.scheduled_time,
        Some(Timestamp {
            seconds: NOW.seconds + 30,
            nanos: 0
        })
    );
    assert_eq!(signal(&h.heartbeat()?).scheduled_time, next.scheduled_time);
    Ok(())
}

#[test]
fn future_start_is_deferred_until_its_utc_instant() -> Result<()> {
    let mut h = Schedule::new()?;
    let mut config = options(30.0);
    config.start_at = Some("2025-01-02T01:00:00+01:00".parse()?);
    h.create(config)?;
    let actions = h.heartbeat()?;
    let next = signal(&actions);
    assert_eq!(next.name, "run_schedule");
    assert_eq!(
        next.scheduled_time,
        Some(Timestamp {
            seconds: NOW.seconds + 86400,
            nanos: 0
        })
    );
    assert!(h.read().last_run_at.is_none());
    assert_eq!(
        h.read().next_run_at.unwrap().to_string(),
        "2025-01-02T01:00:00+01:00"
    );
    Ok(())
}

#[test]
fn expiry_requests_delete_and_late_delivery_cannot_resurrect_state() -> Result<()> {
    let mut h = Schedule::new()?;
    let mut config = options(30.0);
    config.start_at = Some("2024-12-31T22:00:00Z".parse()?);
    config.end_at = Some("2024-12-31T23:00:00Z".parse()?);
    h.create(config)?;
    let token = h.read().execution_token;
    let actions = h.heartbeat()?;
    assert_eq!(signal(&actions).name, "delete");
    assert!(signal(&actions).input.is_none());
    h.apply("delete", Value::Null)?;
    assert!(h.state.is_none());
    assert!(h.apply("run_schedule", json!(token))?.is_empty());
    assert!(h.state.is_none());
    h.create(options(30.0))?;
    h.apply("delete", Value::Null)?;
    assert!(h.state.is_none());
    Ok(())
}

#[test]
fn malformed_or_misdirected_mutations_leave_the_checkpoint_untouched() -> Result<()> {
    let mut h = Schedule::new()?;
    h.create(options(30.0))?;
    let before = h.state.clone();
    for (op, input) in [
        (
            "create_schedule",
            json!({"schedule_id":"elsewhere","orchestration_name":"x","interval_seconds":10}),
        ),
        ("update_schedule", json!({"tags":{"k":"v"}})),
        ("update_schedule", json!({"interval_seconds":0})),
        ("unknown_op", Value::Null),
    ] {
        let result = h.invoke(op, input)?;
        assert!(matches!(
            result.results[0].result_type,
            Some(Outcome::Failure(_))
        ));
        assert!(result.actions.is_empty());
        assert_eq!(h.state, before);
    }
    Ok(())
}

#[test]
fn scheduling_is_opt_in_and_capabilities_freeze_on_start() -> Result<()> {
    let mut worker = ScheduleWorker::default();
    let feature = wire::WorkerCapability::ScheduledTasks;
    assert!(!worker.capabilities().contains(&i32::from(feature)));
    assert!(worker.start().is_err());
    worker.configure_scheduled_tasks()?;
    assert!(worker.capabilities().contains(&i32::from(feature)));
    let subscription = worker.start()?;
    assert!(
        subscription
            .request()
            .capabilities
            .contains(&i32::from(feature))
    );
    assert!(subscription.routing.entity("schedule"));
    assert!(!subscription.routing.entity("counter"));
    assert!(!subscription.routing.activity("other", ""));
    assert!(
        subscription
            .routing
            .orchestration("execute_schedule_operation_orchestrator", "")
    );
    assert!(!subscription.routing.orchestration("my_orch", ""));
    assert!(worker.add_capability(feature).is_err());
    assert!(worker.configure_scheduled_tasks().is_err());
    Ok(())
}

#[test]
fn system_workflow_routes_create_to_the_registered_schedule_entity() -> Result<()> {
    for version in [None, Some("2.0")] {
        route_create(version)?;
    }
    Ok(())
}

fn route_create(version: Option<&str>) -> Result<()> {
    let mut worker = ScheduleWorker::default();
    worker.configure_scheduled_tasks()?;
    worker.start()?;
    let event = |kind| wire::HistoryEvent {
        event_id: -1,
        timestamp: Some(NOW),
        event_type: Some(kind),
    };
    let input = json!({"entity_id":ID,"operation_name":"create_schedule","input":options(30.0)});
    let mut turn = wire::OrchestratorRequest {
        instance_id: "system".into(),
        entity_parameters: Some(wire::OrchestratorEntityParameters {
            entity_message_reorder_window: Some(Default::default()),
        }),
        new_events: vec![
            event(Event::OrchestratorStarted(Default::default())),
            event(Event::ExecutionStarted(wire::ExecutionStartedEvent {
                name: "execute_schedule_operation_orchestrator".into(),
                version: version.map(str::to_owned),
                input: Some(input.to_string()),
                ..Default::default()
            })),
        ],
        ..Default::default()
    };
    let item = |request| wire::WorkItem {
        completion_token: "token".into(),
        request: Some(request),
    };
    let Settlement::Orchestration(response) =
        worker.execute_admitted(item(Request::OrchestratorRequest(turn.clone())))?
    else {
        panic!("missing orchestration")
    };
    assert_eq!(response.actions.len(), 1);
    let action = &response.actions[0];
    let Some(Decision::SendEntityMessage(message)) = &action.orchestrator_action_type else {
        panic!("expected entity call")
    };
    let Some(Message::EntityOperationCalled(call)) = &message.entity_message_type else {
        panic!("expected request")
    };
    assert_eq!(call.target_instance_id.as_deref(), Some(ID));
    assert_eq!(call.operation, "create_schedule");
    let mut batch = request(None, &call.operation, call.input.clone());
    batch.operations[0].request_id = call.request_id.clone();
    let Settlement::Entity(result) =
        worker.execute_admitted(item(Request::EntityRequest(batch)))?
    else {
        panic!("missing entity completion")
    };
    let state: ScheduleState = serde_json::from_str(result.entity_state.as_deref().unwrap())?;
    assert_eq!(state.status, Active);
    assert_eq!(result.completion_token, "token");
    let Some(Outcome::Success(done)) = &result.results[0].result_type else {
        panic!("mutation failed")
    };
    turn.past_events = std::mem::take(&mut turn.new_events);
    turn.past_events.push(wire::HistoryEvent {
        event_id: action.id,
        ..event(Event::EntityOperationCalled(call.clone()))
    });
    turn.new_events.push(event(Event::EntityOperationCompleted(
        wire::EntityOperationCompletedEvent {
            request_id: call.request_id.clone(),
            output: done.result.clone(),
        },
    )));
    let Settlement::Orchestration(reply) =
        worker.execute_admitted(item(Request::OrchestratorRequest(turn)))?
    else {
        panic!("missing replay result")
    };
    assert_eq!(reply.actions.len(), 1);
    let Some(Decision::CompleteOrchestration(end)) = &reply.actions[0].orchestrator_action_type
    else {
        panic!("replayed duplicate call")
    };
    assert_eq!(
        end.orchestration_status,
        i32::from(wire::OrchestrationStatus::Completed)
    );
    Ok(())
}
