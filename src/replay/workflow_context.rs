//! Workflow identity, durable time and UUIDs derived from one history traversal.
//! See durabletask-go/task/orchestrator.go and durabletask-python/durabletask/worker.py.

use super::{Context, RolloverProtocol};
use crate::wire::ExecutionStartedEvent;
use anyhow::{Context as _, Result, ensure};
use chrono::DateTime;
use prost_types::Timestamp;
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

const GO_NAMESPACE: Uuid = Uuid::from_u128(0x9e952958_5e33_4daf_827f_2fa12937b875);
// uuid5(NAMESPACE_OID, "9e952958-5e33-4daf-827f-2fa12937b875") in the Python SDK.
const PYTHON_NAMESPACE: Uuid = Uuid::from_u128(0x5bf3dc27_d91d_5ea7_9c3e_9f1f2ae7c309);

#[derive(Default)]
pub(super) struct State {
    name: String,
    version_present: bool,
    parent: Option<String>,
    fields: BTreeMap<String, String>,
    pub(super) tags: HashMap<String, String>,
    saw_clock: bool,
    pub(super) uuid_counter: u64,
}

pub(super) fn valid(time: &Timestamp) -> bool {
    (-62_135_596_800..=253_402_300_799).contains(&time.seconds)
        && (0..1_000_000_000).contains(&time.nanos)
}

impl State {
    pub(super) fn bind(&mut self, start: &mut ExecutionStartedEvent) {
        self.name = std::mem::take(&mut start.name);
        self.version_present = start.version.is_some();
        self.parent = start
            .parent_instance
            .take()
            .and_then(|parent| parent.orchestration_instance)
            .map(|instance| instance.instance_id);
        self.fields = crate::context_fields(&start.tags).into_iter().collect();
        self.tags = crate::user_tags(&start.tags);
    }

    pub(super) fn observe_clock(
        &mut self,
        protocol: RolloverProtocol,
        timestamp: Option<Timestamp>,
    ) -> Option<Timestamp> {
        self.saw_clock = true;
        timestamp.map(|mut time| {
            // Timestamp.ToDatetime() truncates the fraction to whole microseconds.
            // Keep invalid nanos intact so that validation cannot round them into range.
            if protocol == RolloverProtocol::Python && (0..1_000_000_000).contains(&time.nanos) {
                time.nanos -= time.nanos % 1_000;
            }
            time
        })
    }
}

impl Context<'_> {
    /// The orchestration name validated against the execution-start record.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.workflow.name
    }

    /// The immediate parent's instance ID, if present in the execution-start record.
    #[must_use]
    pub fn parent_instance_id(&self) -> Option<&str> {
        self.workflow.parent.as_deref()
    }

    /// The validated workflow version. Python preserves the distinction between
    /// an absent wrapper and an empty string. Go defaults to an empty string.
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        (self.workflow.version_present || self.protocol == RolloverProtocol::Go)
            .then_some(self.version)
    }

    /// Persisted caller fields in stable key order, without worker properties.
    #[must_use]
    pub fn context_fields(&self) -> &BTreeMap<String, String> {
        &self.workflow.fields
    }

    /// Whether the current callback is replaying committed history.
    ///
    /// Use this for diagnostics only. Scheduling and UUID allocation must run
    /// identically during replay and live delivery.
    #[must_use]
    pub fn is_replaying(&self) -> bool {
        self.replaying.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// UTC time of the latest orchestrator-start marker, at the protocol's precision.
    /// Before the first marker, Go starts in year 1 and Python starts in year 1000.
    /// A marker with no timestamp has the protobuf default of the Unix epoch.
    ///
    /// # Errors
    /// Returns an error for seconds or nanoseconds outside the protobuf timestamp range.
    pub fn current_utc_datetime(&self) -> Result<Timestamp> {
        let time = self.clock.unwrap_or(Timestamp {
            seconds: match self.protocol {
                _ if self.workflow.saw_clock => 0,
                RolloverProtocol::Go => -62_135_596_800,
                RolloverProtocol::Python => -30_610_224_000,
            },
            nanos: 0,
        });
        ensure!(valid(&time), "invalid orchestration clock");
        Ok(time)
    }

    /// Allocate the next deterministic UUIDv5 for this replay.
    ///
    /// The counter spans clock changes and is independent of action IDs.
    /// Replaying from the beginning reconstructs the same sequence. These IDs
    /// are predictable and unsuitable for credentials or random tokens.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn decide(ctx: &mut durabletask::Context<'_>) -> anyhow::Result<()> {
    /// let request_id = ctx.new_uuid()?;
    /// ctx.set_status(serde_json::json!({"request": request_id}));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Rejects calls after suspension or terminal rollover, invalid clocks and counter overflow.
    pub fn new_uuid(&mut self) -> Result<String> {
        ensure!(
            !self.waiting && !self.rollover_is_terminal(),
            "workflow cannot allocate a UUID after suspension or completion"
        );
        let time = self.current_utc_datetime()?;
        let utc =
            DateTime::from_timestamp(time.seconds, 0).context("invalid orchestration clock")?;
        let (namespace, fraction, width) = match self.protocol {
            RolloverProtocol::Go => (GO_NAMESPACE, time.nanos / 100, 7),
            RolloverProtocol::Python => (PYTHON_NAMESPACE, time.nanos / 1_000, 6),
        };
        let counter = self.workflow.uuid_counter;
        let next = counter
            .checked_add(1)
            .context("workflow UUID counter overflow")?;
        let seed = format!(
            "{}_{}.{fraction:0width$}Z_{counter}",
            self.instance_id,
            utc.format("%Y-%m-%dT%H:%M:%S")
        );
        self.workflow.uuid_counter = next;
        Ok(Uuid::new_v5(&namespace, seed.as_bytes()).to_string())
    }

    /// Go spelling of [Self::new_uuid]. Both methods consume the same sequence.
    ///
    /// # Errors
    /// Propagates the errors from [Self::new_uuid].
    pub fn new_guid(&mut self) -> Result<String> {
        self.new_uuid()
    }
}
