//! Offline Azure Managed sandbox profiles and activity registration.
//! Wire fields follow Microsoft's durabletask-python sandbox_service.proto.
//! Supply a snapshot of injected settings. No channel is opened here.
use crate::{
    resource_id::{Mode, Options, Prepared},
    wire::{ActivityFilter, WorkItemFilters},
};
use anyhow::{Context, Result, bail, ensure};
use prost::{Enumeration, Message, Oneof};
use std::collections::{HashMap, HashSet};

#[derive(Clone, PartialEq, Eq, Message)]
pub struct Activity {
    #[prost(string, tag = "1")]
    pub name: String,
    /// An empty version owns all versions of this name.
    #[prost(string, tag = "2")]
    pub version: String,
}
impl From<&str> for Activity {
    fn from(name: &str) -> Self {
        Self {
            name: name.into(),
            version: String::new(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct Image {
    #[prost(string, tag = "1")]
    pub image_ref: String,
    #[prost(string, tag = "2")]
    pub managed_identity_client_id: String,
    #[prost(string, repeated, tag = "3")]
    pub entrypoint: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    pub cmd: Vec<String>,
}
#[derive(Clone, PartialEq, Eq, Message)]
pub struct Resources {
    #[prost(string, tag = "1")]
    pub cpu: String,
    #[prost(string, tag = "2")]
    pub memory: String,
}
#[derive(Clone, PartialEq, Message)]
pub struct WorkerProfile {
    #[prost(string, tag = "1")]
    pub worker_profile_id: String,
    #[prost(message, repeated, tag = "2")]
    pub activities: Vec<Activity>,
    #[prost(message, optional, tag = "3")]
    pub image: Option<Image>,
    #[prost(map = "string, string", tag = "4")]
    pub environment_variables: HashMap<String, String>,
    #[prost(int32, tag = "5")]
    pub max_concurrent_activities: i32,
    #[prost(message, optional, tag = "6")]
    pub resources: Option<Resources>,
    #[prost(string, tag = "7")]
    pub scheduler_managed_identity_client_id: String,
}

fn normalize(mut a: Activity) -> Activity {
    a.name = a.name.trim().into();
    a.version = a.version.trim().into();
    a
}
/// Keep the first spelling of each nonempty name and exact version.
pub fn resolve_activities(input: impl IntoIterator<Item = Activity>) -> Vec<Activity> {
    let mut seen = HashSet::new();
    input
        .into_iter()
        .map(normalize)
        .filter(|a| {
            !a.name.is_empty()
                && seen.insert((crate::rollover::python_casefold(&a.name), a.version.clone()))
        })
        .collect()
}

type Claim = (usize, String);
#[derive(Default)]
struct Slot(Vec<Claim>);
impl Slot {
    fn add(&mut self, order: usize, id: &str) {
        // Only the earliest two distinct owners can win a query excluding one ID.
        if self.0.len() < 2 && self.0.iter().all(|(_, owner)| owner != id) {
            self.0.push((order, id.into()));
        }
    }
    fn other(&self, id: &str) -> Option<&Claim> {
        self.0.iter().find(|(_, owner)| owner != id)
    }
}
#[derive(Default)]
struct Versions {
    all: Slot,
    by_version: HashMap<String, Slot>,
}
/// First conflicting profile in registration order, including wildcard owners.
#[derive(Default)]
pub struct OwnerIndex {
    names: HashMap<String, Versions>,
    order: usize,
}
impl OwnerIndex {
    /// Record a resolved activity and its profile ID.
    pub fn add(&mut self, a: &Activity, id: &str) {
        let group = self
            .names
            .entry(crate::rollover::python_casefold(&a.name))
            .or_default();
        group.all.add(self.order, id);
        group
            .by_version
            .entry(a.version.clone())
            .or_default()
            .add(self.order, id);
        self.order += 1;
    }
    /// Look up a resolved activity while excluding the given profile.
    #[must_use]
    pub fn conflict(&self, a: &Activity, id: &str) -> Option<&str> {
        let group = self.names.get(&crate::rollover::python_casefold(&a.name))?;
        let claim = if a.version.is_empty() {
            group.all.other(id)
        } else {
            ["", a.version.as_str()]
                .into_iter()
                .filter_map(|v| group.by_version.get(v)?.other(id))
                .min_by_key(|(order, _)| *order)
        };
        claim.map(|(_, owner)| owner.as_str())
    }
}

const DEFAULT_MAX: i32 = 100;
/// Mutable declaration before validation and wire conversion.
#[derive(Clone, Debug)]
pub struct ProfileOptions {
    pub worker_profile_id: String,
    pub image: Image,
    pub scheduler_managed_identity_client_id: String,
    pub cpu: String,
    pub memory: String,
    pub environment_variables: HashMap<String, String>,
    pub max_concurrent_activities: i32,
    pub activities: Vec<Activity>,
}
impl ProfileOptions {
    #[must_use]
    pub fn new(id: &str) -> Self {
        Self {
            worker_profile_id: id.trim().into(),
            image: Image::default(),
            scheduler_managed_identity_client_id: String::new(),
            cpu: "1000m".into(),
            memory: "2048Mi".into(),
            environment_variables: HashMap::new(),
            max_concurrent_activities: DEFAULT_MAX,
            activities: Vec::new(),
        }
    }
    /// Register an activity. A name alone denotes all versions.
    ///
    /// # Errors
    /// Rejects blank names.
    pub fn add_activity(&mut self, activity: impl Into<Activity>) -> Result<()> {
        let a = normalize(activity.into());
        ensure!(!a.name.is_empty(), "Sandbox activity name is required.");
        self.activities.push(a);
        Ok(())
    }
    /// Register a batch in iteration order.
    ///
    /// # Errors
    /// Stops at the first blank name.
    pub fn add_activities(&mut self, activities: impl IntoIterator<Item = Activity>) -> Result<()> {
        for a in activities {
            self.add_activity(a)?;
        }
        Ok(())
    }
    /// Infer the final Rust path component of a named two-argument activity.
    /// Use an explicit name for stable cross-build registrations.
    ///
    /// # Errors
    /// Rejects closures and erased function pointers without an item name.
    pub fn add_function<F, C, I, O>(&mut self, handler: F, version: Option<&str>) -> Result<()>
    where
        F: Fn(C, I) -> O,
    {
        let path = std::any::type_name_of_val(&handler);
        let (_, name) = path
            .rsplit_once("::")
            .context("expected a named activity function")?;
        ensure!(
            name.chars().all(|c| c.is_alphanumeric() || c == '_') && !path.starts_with("fn("),
            "expected a named activity function"
        );
        self.add_activity(Activity {
            name: name.into(),
            version: version.unwrap_or_default().into(),
        })
    }
    /// Consume a declaration and construct its protobuf profile.
    ///
    /// # Errors
    /// Rejects missing IDs, activities, image reference, invalid limits and ADC quantities.
    pub fn build(mut self) -> Result<WorkerProfile> {
        let id = self.worker_profile_id.trim();
        ensure!(!id.is_empty(), "Sandbox worker profile ID required");
        let activities = resolve_activities(self.activities);
        ensure!(
            !activities.is_empty(),
            "Sandbox worker profile '{id}' requires at least one activity."
        );
        ensure!(
            self.max_concurrent_activities > 0,
            "Expected positive concurrency"
        );
        self.image.image_ref = self.image.image_ref.trim().into();
        ensure!(
            !self.image.image_ref.is_empty(),
            "Expected a container image reference"
        );
        let scheduler = self.scheduler_managed_identity_client_id.trim();
        ensure!(
            !scheduler.is_empty(),
            "Expected the managed identity client ID workers use to connect to Durable Task Scheduler."
        );
        self.image.managed_identity_client_id = self.image.managed_identity_client_id.trim().into();
        ensure!(
            !self.image.managed_identity_client_id.is_empty(),
            "Expected the managed identity client ID used to pull the worker image."
        );
        for args in [&mut self.image.entrypoint, &mut self.image.cmd] {
            args.retain_mut(|arg| {
                *arg = arg.trim().into();
                !arg.is_empty()
            });
        }
        let resources = resources(self.cpu.trim(), self.memory.trim())?;
        Ok(WorkerProfile {
            worker_profile_id: id.into(),
            activities,
            image: Some(self.image),
            environment_variables: self.environment_variables,
            max_concurrent_activities: self.max_concurrent_activities,
            resources: Some(resources),
            scheduler_managed_identity_client_id: scheduler.into(),
        })
    }
}
/// Build profiles in declaration order with exclusive routing across profiles.
///
/// # Errors
/// Reports invalid profiles, duplicate profile IDs or overlapping activities.
pub fn build_profiles(
    options: impl IntoIterator<Item = ProfileOptions>,
) -> Result<Vec<WorkerProfile>> {
    let mut index = OwnerIndex::default();
    let mut ids = HashSet::new();
    let mut profiles = Vec::new();
    for option in options {
        let profile = option.build()?;
        let id = &profile.worker_profile_id;
        ensure!(
            ids.insert(id.clone()),
            "Sandbox worker profile '{id}' is declared more than once."
        );
        for a in &profile.activities {
            if let Some(first) = index.conflict(a, id) {
                let label = if a.version.is_empty() {
                    a.name.clone()
                } else {
                    format!("{}@{}", a.name, a.version)
                };
                bail!(
                    "Sandbox activity '{label}' is assigned to both worker profile '{first}' and '{id}'."
                )
            }
            index.add(a, id);
        }
        profiles.push(profile);
    }
    Ok(profiles)
}

// Exact fixed-point conversion prevents rounding fractional MiB up to a tier.
fn scaled(raw: &str, factor: u64) -> Option<u64> {
    let raw = raw.strip_prefix('+').unwrap_or(raw);
    let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
    if whole.is_empty() && frac.is_empty() {
        return None;
    }
    let frac = frac.trim_end_matches('0');
    let divisor = 10u64.checked_pow(frac.len().try_into().ok()?)?;
    let mut value = 0u64;
    for b in whole.bytes().chain(frac.bytes()) {
        if !b.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    let units = value.checked_mul(factor)?;
    (units.is_multiple_of(divisor)).then_some(units / divisor)
}
fn resources(cpu: &str, memory: &str) -> Result<Resources> {
    let milli = if let Some(m) = cpu.strip_suffix(['m', 'M']) {
        m.parse::<u64>().ok()
    } else {
        scaled(cpu, 1000)
    };
    let milli = milli
        .filter(|m| (250..=16000).contains(m) && m.is_multiple_of(250))
        .context("Invalid ADC CPU tier")?;
    let lower = memory.to_ascii_lowercase();
    let mib = if let Some(g) = lower.strip_suffix("gi") {
        scaled(g, 1024)
    } else {
        scaled(lower.strip_suffix("mi").unwrap_or(&lower), 1)
    };
    ensure!(
        mib.is_some_and(|m| m > 0 && m <= milli * 2048 / 1000),
        "Invalid memory quantity for ADC CPU tier"
    );
    Ok(Resources {
        cpu: cpu.into(),
        memory: memory.into(),
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enumeration)]
#[repr(i32)]
pub enum Provider {
    Unspecified = 0,
    AcaSessionPool = 1,
    Sandbox = 2,
}
#[derive(Clone, PartialEq, Message)]
pub struct Start {
    #[prost(string, tag = "1")]
    pub task_hub: String,
    #[prost(int32, tag = "2")]
    pub max_activities_count: i32,
    #[prost(enumeration = "Provider", tag = "3")]
    pub sandbox_provider: i32,
    #[prost(string, tag = "4")]
    pub dts_sandbox_identifier: String,
    #[prost(string, tag = "5")]
    pub worker_profile_id: String,
    #[prost(message, repeated, tag = "6")]
    pub activities: Vec<Activity>,
}
#[derive(Clone, PartialEq, Message)]
pub struct Heartbeat {
    #[prost(int32, tag = "1")]
    pub active_activities_count: i32,
}
#[derive(Clone, PartialEq, Oneof)]
pub enum Payload {
    #[prost(message, tag = "1")]
    Start(Start),
    #[prost(message, tag = "2")]
    Heartbeat(Heartbeat),
}
#[derive(Clone, PartialEq, Message)]
pub struct WorkerMessage {
    #[prost(oneof = "Payload", tags = "1,2")]
    pub message: Option<Payload>,
}
impl WorkerMessage {
    /// Build the first registration message.
    ///
    /// # Errors
    /// Rejects missing hub, profile, sandbox ID, activities or positive capacity.
    pub fn start(
        hub: &str,
        profile: &str,
        max: i32,
        activities: impl IntoIterator<Item = Activity>,
        provider: Option<&str>,
        sandbox_id: Option<&str>,
    ) -> Result<Self> {
        let activities = resolve_activities(activities);
        ensure!(
            !hub.trim().is_empty() && !profile.trim().is_empty(),
            "Missing hub or profile ID"
        );
        ensure!(max > 0, "Expected positive capacity");
        ensure!(
            !activities.is_empty(),
            "Expected at least one registered activity"
        );
        let id = sandbox_id.unwrap_or_default().trim();
        ensure!(!id.is_empty(), "Expected a DTS sandbox ID");
        let provider = match provider
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "sandbox" => Provider::Sandbox,
            "acasessionpool" => Provider::AcaSessionPool,
            _ => Provider::Unspecified,
        };
        Ok(Self {
            message: Some(Payload::Start(Start {
                task_hub: hub.trim().into(),
                worker_profile_id: profile.trim().into(),
                max_activities_count: max,
                activities,
                sandbox_provider: provider as i32,
                dts_sandbox_identifier: id.into(),
            })),
        })
    }
    /// Build an activity count update.
    ///
    /// # Errors
    /// Rejects negative counts.
    pub fn heartbeat(count: i32) -> Result<Self> {
        ensure!(count >= 0, "Negative active activity count");
        Ok(Self {
            message: Some(Payload::Heartbeat(Heartbeat {
                active_activities_count: count,
            })),
        })
    }
}

/// Offline worker routing snapshot. Use a shared credential handle as C.
pub struct Routing<C> {
    pub endpoint: String,
    pub secure_channel: bool,
    pub task_hub: String,
    pub worker_profile_id: String,
    pub max_activities: i32,
    pub scheduler: Prepared<C>,
    pub credential: C,
    provider: Option<String>,
    sandbox_id: String,
}
impl<C: Clone> Routing<C> {
    /// Resolve injected settings and pin the audience for subsequent RPCs.
    /// The supplied factory receives the injected managed identity client ID.
    ///
    /// # Errors
    /// Rejects missing or invalid settings and propagates credential factory errors.
    pub fn from_env(
        env: &HashMap<String, String>,
        resource: Option<&str>,
        managed_identity: impl FnOnce(&str) -> Result<C>,
    ) -> Result<Self> {
        let required = |key: &str| {
            env.get(key)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .with_context(|| format!("Sandbox worker requires {key}"))
        };
        let endpoint = required("DTS_ENDPOINT")?;
        let hub = required("DTS_TASK_HUB")?;
        ensure!(
            env.get("DTS_AUTHENTICATION")
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("ManagedIdentity")),
            "DTS_AUTHENTICATION must be ManagedIdentity"
        );
        let id = required("DTS_UMI_CLIENT_ID")?;
        let max = match env.get("DTS_SANDBOX_MAX_ACTIVITIES") {
            None => DEFAULT_MAX,
            Some(s) => s
                .trim()
                .parse::<i32>()
                .ok()
                .filter(|n| *n > 0)
                .context("DTS_SANDBOX_MAX_ACTIVITIES must be a positive integer")?,
        };
        let sandbox_id = required("DTS_SANDBOX_ID")?;
        let profile = required("DTS_WORKER_PROFILE_ID")?;
        let region = env.get("REGION_NAME").map(String::as_str);
        let mut opts = Options::new(endpoint, hub, region);
        opts.mode = Mode::ManagedIdentity;
        if let Some(raw) = resource {
            opts.resource_id = raw.into();
        }
        // Match the Python parameter name in validation diagnostics.
        opts.validate().map_err(|e| {
            anyhow::anyhow!("{}", e.to_string().replace("resource ID", "resource_id"))
        })?;
        let credential = managed_identity(id)?;
        let scheduler = opts.prepare(region, |_| Ok(credential.clone()))?;
        let lower = endpoint.to_ascii_lowercase();
        Ok(Self {
            endpoint: endpoint.into(),
            secure_channel: !lower.starts_with("http://") && !lower.starts_with("grpc://"),
            task_hub: hub.into(),
            worker_profile_id: profile.into(),
            max_activities: max,
            scheduler,
            credential,
            provider: env.get("DTS_SANDBOX_PROVIDER").cloned(),
            sandbox_id: sandbox_id.into(),
        })
    }
    /// Project one activity registration set into a filter and start message.
    ///
    /// # Errors
    /// Rejects empty registrations and invalid start fields.
    pub fn register(
        &self,
        activities: impl IntoIterator<Item = Activity>,
    ) -> Result<(WorkItemFilters, WorkerMessage)> {
        let activities = resolve_activities(activities);
        let filters = WorkItemFilters {
            activities: activities
                .iter()
                .map(|a| {
                    if a.version.is_empty() {
                        ActivityFilter::new(&a.name, &[])
                    } else {
                        ActivityFilter::new(&a.name, &[&a.version])
                    }
                })
                .collect(),
            ..Default::default()
        };
        let start = WorkerMessage::start(
            &self.task_hub,
            &self.worker_profile_id,
            self.max_activities,
            activities,
            self.provider.as_deref(),
            Some(&self.sandbox_id),
        )?;
        Ok((filters, start))
    }
}
