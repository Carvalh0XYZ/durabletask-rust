//! Schedule entity from durabletask-go/durabletaskscheduler/scheduled_tasks.go.
//! The entity worker commits each checkpoint with its start and signal actions.

use super::{
    ScheduleError, ScheduledTask, check_identity, check_keys, go_timestamp,
    operation::invalid,
    timing::{self, GoTimeSpan, RunTiming},
    wrapper::TaskRequest,
};
use crate::{
    EntityId, Workflow,
    entity_dispatch::{EntityContext, EntityRegistry},
    scheduled_models::{ScheduleRetryPolicy, null_as_empty},
    wire::StartNewOrchestrationAction,
};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;
use uuid::Uuid;

type Instant = DateTime<Utc>;

fn decode_time<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Instant>, D::Error> {
    let raw = Option::<String>::deserialize(d)?;
    let t = raw
        .map(|s| s.parse::<Instant>())
        .transpose()
        .map_err(serde::de::Error::custom)?;
    timing::present(t).map_err(serde::de::Error::custom)
}
fn encode_time<S: Serializer>(t: &Option<Instant>, s: S) -> Result<S::Ok, S::Error> {
    t.map(go_timestamp).serialize(s)
}

// Keep the Go state separate from the Python dashboard model. The latter
// rounds to microseconds and accepts unknown statuses as uninitialized.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct State {
    pub status: u8,
    #[serde(default)]
    pub execution_token: String,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub last_run_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub next_run_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub schedule_created_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub schedule_last_modified_at: Option<Instant>,
    pub schedule_configuration: Option<Config>,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct Config {
    pub schedule_id: String,
    pub orchestration_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub orchestration_input: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub orchestration_instance_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub orchestration_version: String,
    pub interval: GoTimeSpan,
    #[serde(default)]
    pub start_immediately_if_late: bool,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub start_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "decode_time",
        serialize_with = "encode_time"
    )]
    pub end_at: Option<Instant>,
    #[serde(
        default,
        deserialize_with = "null_as_empty",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub tags: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_as_empty",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub context_fields: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<ScheduleRetryPolicy>,
}

// Report rejected options with the type that schedule clients recover.
fn rejected(error: impl std::fmt::Display) -> anyhow::Error {
    invalid(&error.to_string())
}

impl Config {
    fn validate(&self, key: &str) -> Result<()> {
        self.check(key).map_err(rejected)
    }

    fn check(&self, key: &str) -> Result<(), ScheduleError> {
        for (ok, message) in [
            (
                !key.is_empty() && self.schedule_id == key,
                "schedule ID does not match entity",
            ),
            (
                !self.orchestration_name.is_empty(),
                "orchestration name is required",
            ),
            (
                self.interval.duration().as_secs() >= 1,
                "interval must be at least one second",
            ),
            (
                !self.start_at.zip(self.end_at).is_some_and(|(s, e)| s > e),
                "start time cannot be later than end time",
            ),
        ] {
            if !ok {
                return Err(ScheduleError::Validation(message.into()));
            }
        }
        check_identity(
            &self.orchestration_instance_id,
            &self.schedule_id,
            self.retry_policy.is_some(),
        )?;
        check_keys("tag", &self.tags)?;
        check_keys("context field", &self.context_fields)
    }

    // An orchestration can attach these options to a child. An entity start cannot.
    fn needs_wrapper(&self) -> bool {
        !self.tags.is_empty() || !self.context_fields.is_empty() || self.retry_policy.is_some()
    }

    fn start(&self, due: Instant, default_version: &str) -> Result<StartNewOrchestrationAction> {
        let version = if self.orchestration_version.is_empty() {
            default_version
        } else {
            &self.orchestration_version
        };
        if self.needs_wrapper() {
            let request = TaskRequest {
                orchestration_name: self.orchestration_name.clone(),
                orchestration_input: self.orchestration_input.clone(),
                orchestration_instance_id: self.instance_id(due),
                orchestration_version: version.to_owned(),
                tags: self.tags.clone(),
                context_fields: self.context_fields.clone(),
                retry_policy: self.retry_policy.clone(),
            };
            // An empty instance ID selects a deterministic one for this delivery.
            return Ok(StartNewOrchestrationAction {
                name: ScheduledTask::NAME.into(),
                version: Some(ScheduledTask::VERSION.into()),
                input: Some(serde_json::to_string(&request)?),
                ..Default::default()
            });
        }
        Ok(StartNewOrchestrationAction {
            name: self.orchestration_name.clone(),
            instance_id: self.instance_id(due),
            version: (!version.is_empty()).then(|| version.to_owned()),
            input: (!self.orchestration_input.is_empty()).then(|| self.orchestration_input.clone()),
            ..Default::default()
        })
    }

    fn instance_id(&self, at: Instant) -> String {
        if !self.orchestration_instance_id.is_empty() {
            return self.orchestration_instance_id.clone();
        }
        format!(
            "{}-{}.{:07}+00:00",
            self.schedule_id,
            at.format("%Y-%m-%dT%H:%M:%S"),
            at.timestamp_subsec_nanos() / 100
        )
    }

    fn patch(&self, input: Value) -> Result<Self> {
        let mut fields = serde_json::to_value(self)?;
        for (key, value) in input
            .as_object()
            .ok_or_else(|| invalid("schedule patch must be an object"))?
        {
            if key == "ScheduleId" {
                return Err(invalid("schedule ID cannot be updated"));
            }
            // Null preserves a map. An empty object replaces it and clears the values.
            if value.is_null()
                || (matches!(
                    key.as_str(),
                    "OrchestrationName"
                        | "OrchestrationInput"
                        | "OrchestrationInstanceId"
                        | "OrchestrationVersion"
                ) && value == "")
            {
                continue;
            }
            fields[key] = value.clone();
        }
        // Reject unknown fields instead of silently dropping delivery options.
        serde_json::from_value(fields).map_err(rejected)
    }
}

const ACTIVE: u8 = 1;
const PAUSED: u8 = 2;

impl State {
    fn transition(&self, ctx: &EntityContext<'_>, allowed: bool, to: u8) -> Result<()> {
        if allowed {
            return Ok(());
        }
        let id = self
            .schedule_configuration
            .as_ref()
            .map_or(ctx.id().key(), |c| &c.schedule_id);
        let op = ctx.operation();
        Err(
            crate::entity_dispatch::OperationFailure(crate::wire::TaskFailureDetails {
                error_type: "ScheduleInvalidTransitionException".into(),
                error_message: format!("invalid {op} transition for schedule {id:?}"),
                properties: [
                    ("scheduleId".into(), prost_types::Value::from(id.to_owned())),
                    ("operation".into(), prost_types::Value::from(op.to_owned())),
                    (
                        "from".into(),
                        prost_types::Value::from(f64::from(self.status)),
                    ),
                    ("to".into(), prost_types::Value::from(f64::from(to))),
                ]
                .into(),
                ..Default::default()
            })
            .into(),
        )
    }
    fn config(&self) -> Result<&Config> {
        self.schedule_configuration
            .as_ref()
            .context("missing schedule configuration")
    }
    fn signal(&self, ctx: &mut EntityContext<'_>, op: &str, at: Option<Instant>) -> Result<()> {
        let target = EntityId::new("Schedule", &self.config()?.schedule_id)?;
        let when = at.map(|at| Timestamp {
            seconds: at.timestamp(),
            nanos: at.timestamp_subsec_nanos() as i32,
        });
        ctx.signal(
            &target,
            op,
            Some(Value::String(self.execution_token.clone())),
            when,
        )
    }
    fn rotate(&mut self) {
        self.execution_token = Uuid::new_v4().simple().to_string();
    }
    fn run(
        &mut self,
        ctx: &mut EntityContext<'_>,
        now: Instant,
        default_version: &str,
    ) -> Result<()> {
        self.transition(ctx, self.status == ACTIVE, ACTIVE)?;
        let config = self.config()?;
        config.validate(ctx.id().key())?;
        if config.end_at.is_some_and(|end| now > end) {
            self.next_run_at = None;
            return self.signal(ctx, "delete", None);
        }
        let mut timing = RunTiming {
            start_at: config.start_at,
            created_at: self.schedule_created_at,
            last_run_at: self.last_run_at,
            next_run_at: self.next_run_at,
            interval: config.interval.duration(),
            start_immediately_if_late: config.start_immediately_if_late,
        };
        let due = timing.next_run(now)?;
        if due <= now {
            ctx.start_orchestration(config.start(due, default_version)?)?;
            self.last_run_at = Some(due);
            timing.last_run_at = self.last_run_at;
            timing.next_run_at = None;
            self.next_run_at = Some(timing.next_run(now)?);
        } else {
            self.next_run_at = Some(due);
        }
        self.signal(ctx, "RunSchedule", self.next_run_at)
    }
}

fn execute(ctx: &mut EntityContext<'_>, default_version: &str) -> Result<()> {
    let mut state = ctx.state::<State>()?.unwrap_or_default();
    let at = ctx.current_time();
    let now =
        Instant::from_timestamp(at.seconds, at.nanos.try_into()?).context("invalid entity time")?;
    let op = ctx.operation().to_ascii_lowercase();
    ensure!(state.status <= PAUSED, "unknown schedule status");
    match op.as_str() {
        "delete" => {
            let token = ctx.optional_input::<String>()?.unwrap_or_default();
            if token.is_empty() || token == state.execution_token {
                ctx.delete_state();
            }
            return Ok(());
        }
        "createschedule" => {
            let config = ctx
                .input::<Config>()
                .map_err(|e| invalid(&format!("{e:#}")))?;
            config.validate(ctx.id().key())?;
            state.schedule_configuration = Some(config);
            state.status = ACTIVE;
            state.schedule_created_at.get_or_insert(now);
            state.schedule_last_modified_at = Some(now);
            state.next_run_at = None;
            state.rotate();
            state.signal(ctx, "RunSchedule", None)?;
        }
        "updateschedule" => {
            state.transition(ctx, state.status != 0, state.status)?;
            let old = state.config()?;
            let new = old.patch(ctx.input()?)?;
            new.validate(ctx.id().key())?;
            if *old == new {
                return Ok(());
            }
            if old.interval != new.interval
                || old.start_at != new.start_at
                || old.start_immediately_if_late != new.start_immediately_if_late
            {
                state.next_run_at = None;
            }
            state.schedule_configuration = Some(new);
            state.schedule_last_modified_at = Some(now);
            state.rotate();
            if state.status == ACTIVE {
                // Re-evaluate immediately, even if the saved deadline did not change.
                state.signal(ctx, "RunSchedule", None)?;
            }
        }
        "pauseschedule" => {
            state.transition(ctx, state.status == ACTIVE, PAUSED)?;
            state.config()?;
            state.status = PAUSED;
            state.next_run_at = None;
            state.rotate();
        }
        "resumeschedule" => {
            state.transition(ctx, state.status == PAUSED, ACTIVE)?;
            state.config()?.validate(ctx.id().key())?;
            state.status = ACTIVE;
            state.next_run_at = None;
            state.signal(ctx, "RunSchedule", None)?;
        }
        "runschedule" => {
            let token = ctx.input::<String>()?;
            if state.status == 0 {
                ctx.delete_state();
                return Ok(());
            }
            if token != state.execution_token {
                return Ok(());
            }
            ensure!(!token.is_empty(), "missing schedule execution token");
            state.run(ctx, now, default_version)?;
        }
        _ => bail!("unsupported schedule operation {}", ctx.operation()),
    }
    ctx.set_state(&state)
}

/// Register the Go-compatible Schedule entity.
///
/// Run this registry on an entity worker. [`super::ScheduleOperation`] must run
/// on another connection to deliver client mutations. A schedule without tags,
/// context fields and retries starts its target directly. Any of these options
/// starts [`ScheduledTask`] instead, so a worker for it must also run. The
/// default version applies to the target and never to the system workflows.
///
/// # Errors
/// Returns an error if the Schedule entity is already registered.
pub fn register_schedule_entity(
    registry: &mut EntityRegistry,
    default_version: &str,
) -> Result<()> {
    let version = default_version.to_owned();
    registry.register("Schedule", move |ctx| {
        execute(ctx, &version)?;
        Ok(None::<()>)
    })
}
