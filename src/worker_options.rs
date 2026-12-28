//! Prepare Go-compatible scheduler subscriptions and local work selection.
//!
//! Pass a snapshot of registered names and versions to [WorkerOptions::prepare].
//! Always apply [Routing] before reading payloads. DTS cannot express a mix of
//! unrestricted and restricted kinds, so the request can omit all wire filters
//! while local restrictions still apply.

use crate::{
    VersionMatch, lower_invariant,
    payload::{PayloadCodec, PayloadPolicy},
    version_compare::compare_task_versions,
    wire::{
        ActivityFilter, EntityFilter, GetWorkItemsRequest, OrchestrationFilter, WorkItemFilters,
        WorkerCapability,
    },
    worker::REJECT_ALL,
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

const SECOND: i64 = 1_000_000_000;

/// A bounded exponential delay schedule with optional reconnect jitter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    base: u64,
    cap: u64,
    current: u64,
}

impl Backoff {
    /// Set inclusive delay bounds in nanoseconds.
    ///
    /// # Errors
    /// Rejects nonpositive or inverted bounds.
    pub fn new(base_ns: i64, cap_ns: i64) -> Result<Self> {
        ensure!(base_ns > 0 && cap_ns >= base_ns, "invalid delay bounds");
        let base = u64::try_from(base_ns)?;
        Ok(Self {
            base,
            cap: u64::try_from(cap_ns)?,
            current: base,
        })
    }

    fn double(&self, delay: u64) -> u64 {
        delay.saturating_mul(2).min(self.cap)
    }

    /// Compute the deterministic delay for a one-based retry attempt.
    #[must_use]
    pub fn delay(&self, attempt: u32) -> Duration {
        let mut delay = self.base;
        for _ in 1..attempt {
            if delay == self.cap {
                break;
            }
            delay = self.double(delay);
        }
        Duration::from_nanos(delay)
    }

    /// Return the current delay and advance without applying jitter.
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current;
        self.current = self.double(delay);
        Duration::from_nanos(delay)
    }

    /// Sample within 25 percent of the current delay, clipped to the bounds.
    /// The sampler receives an exclusive upper bound. Jitter never compounds.
    ///
    /// # Errors
    /// An out-of-range sample leaves the schedule unchanged.
    pub fn next_with_jitter(&mut self, sample: impl FnOnce(u64) -> u64) -> Result<Duration> {
        let jitter = self.current / 4;
        let low = (self.current - jitter).max(self.base);
        let high = self.current.saturating_add(jitter).min(self.cap);
        let width = high - low + 1;
        let offset = if width == 1 { 0 } else { sample(width) };
        ensure!(offset < width, "jitter sample exceeds the requested range");
        self.current = self.double(self.current);
        Ok(Duration::from_nanos(low + offset))
    }

    /// Restart the schedule at its initial delay.
    pub fn reset(&mut self) {
        self.current = self.base;
    }
}

/// Worker configuration before validation. Signed nanoseconds retain the
/// range and invalid values of Go duration settings at the configuration boundary.
#[derive(Clone, Debug)]
pub struct WorkerOptions {
    /// Maximum concurrent orchestration work items.
    pub orchestrations: i64,
    /// Maximum concurrent activity work items.
    pub activities: i64,
    /// Maximum concurrent entity batches.
    pub entities: i64,
    /// Handshake deadline in nanoseconds.
    pub hello_ns: i64,
    /// Maximum stream silence in nanoseconds.
    pub idle_ns: i64,
    /// Unary call deadline in nanoseconds.
    pub rpc_ns: i64,
    /// Initial and maximum reconnect delays in nanoseconds.
    pub reconnect_ns: (i64, i64),
    /// Maximum attempts per transient RPC failure.
    pub retry_attempts: i64,
    /// Initial and maximum retry delays in nanoseconds.
    pub retry_ns: (i64, i64),
    /// Durable timer override in nanoseconds. Zero restores the three-day default.
    pub timer_ns: Option<i64>,
    /// Capability codes in advertisement order.
    pub capabilities: Vec<i32>,
    /// Choose unrestricted, explicit or registry-based routing.
    pub selection: Selection,
    /// Task version policy for automatic routing.
    pub policy: VersionPolicy,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        let concurrency = i64::try_from(cores).unwrap_or(i64::MAX).saturating_mul(100);
        Self {
            orchestrations: concurrency,
            activities: concurrency,
            entities: concurrency,
            hello_ns: 30 * SECOND,
            idle_ns: 120 * SECOND,
            rpc_ns: 30 * SECOND,
            reconnect_ns: (SECOND / 5, 15 * SECOND),
            retry_attempts: 10,
            retry_ns: (SECOND / 5, 15 * SECOND),
            timer_ns: None,
            capabilities: vec![WorkerCapability::HistoryStreaming.into()],
            selection: Selection::default(),
            policy: VersionPolicy::default(),
        }
    }
}

/// A validated subscription with independent schedules for reconnect and RPC retry.
#[derive(Clone, Debug)]
pub struct WorkerSubscription {
    request: GetWorkItemsRequest,
    /// Local checks to run even when the wire request has no filters.
    pub routing: Routing,
    /// Deadline for Hello.
    pub hello: Duration,
    /// Maximum stream silence.
    pub idle: Duration,
    /// Deadline for individual unary RPCs.
    pub rpc: Duration,
    /// Reconnect delay generator.
    pub reconnect: Backoff,
    /// Transient RPC retry schedule.
    pub retry: Backoff,
    /// Maximum transient RPC attempts.
    pub retry_attempts: u64,
    /// Explicit override for durable timer splitting, if configured.
    pub timer_interval: Option<Duration>,
}

impl WorkerSubscription {
    /// Create the GetWorkItems body for an initial connection or reconnect.
    #[must_use]
    pub fn request(&self) -> GetWorkItemsRequest {
        GetWorkItemsRequest {
            work_item_filters: self.routing.wire(),
            ..self.request.clone()
        }
    }
}

fn limit(kind: &str, value: i64) -> Result<i32> {
    ensure!(value > 0, "{kind} concurrency must be positive");
    i32::try_from(value).with_context(|| format!("{kind} concurrency exceeds i32::MAX"))
}

fn timeout(kind: &str, nanos: i64) -> Result<Duration> {
    ensure!(nanos > 0, "{kind} timeout must be positive");
    Ok(Duration::from_nanos(u64::try_from(nanos)?))
}

impl WorkerOptions {
    /// Validate options and derive wire and local selection before connecting.
    ///
    /// # Errors
    /// Rejects invalid concurrency, timing, capabilities, filters or strict
    /// registrations. Use [Self::prepare_with_payloads] for external payloads.
    pub fn prepare(self, registry: Registry<'_>) -> Result<WorkerSubscription> {
        self.build(registry, false)
    }

    /// Advertise external payload support when preparing a worker with a codec.
    /// Use the same codec to hydrate deliveries and externalize completions.
    ///
    /// # Errors
    /// Rejects a disabled codec or any invalid settings listed in [Self::prepare].
    pub fn prepare_with_payloads<S: PayloadPolicy + ?Sized>(
        self,
        registry: Registry<'_>,
        codec: &PayloadCodec<'_, S>,
    ) -> Result<WorkerSubscription> {
        ensure!(
            codec.limits().1 > 0,
            "large-payload capability requires an enabled codec"
        );
        self.build(registry, true)
    }

    fn build(self, registry: Registry<'_>, payloads: bool) -> Result<WorkerSubscription> {
        let mut capabilities = Vec::new();
        let mut seen = HashSet::new();
        let large = i32::from(WorkerCapability::LargePayloads);
        for code in self
            .capabilities
            .into_iter()
            .chain(payloads.then_some(large))
        {
            ensure!(
                matches!(
                    WorkerCapability::try_from(code),
                    Ok(WorkerCapability::HistoryStreaming
                        | WorkerCapability::ScheduledTasks
                        | WorkerCapability::LargePayloads)
                ),
                "unsupported worker capability {code}"
            );
            ensure!(
                code != large || payloads,
                "large-payload capability requires an enabled codec"
            );
            if seen.insert(code) {
                capabilities.push(code);
            }
        }
        let request = GetWorkItemsRequest {
            max_concurrent_orchestration_work_items: limit("orchestration", self.orchestrations)?,
            max_concurrent_activity_work_items: limit("activity", self.activities)?,
            max_concurrent_entity_work_items: limit("entity", self.entities)?,
            capabilities,
            work_item_filters: None,
        };
        ensure!(self.retry_attempts > 0, "retry attempts must be positive");
        let timer_interval = self
            .timer_ns
            .map(|n| timeout("timer", if n == 0 { 3 * 86400 * SECOND } else { n }))
            .transpose()?;
        let routing = match self.selection {
            Selection::Unrestricted => Routing::default(),
            Selection::Explicit(filters) => {
                let routing = filters.compile()?;
                registry.validate_names(&routing.0.named)?;
                routing
            }
            Selection::Automatic => {
                registry.validate_strict(&self.policy)?;
                registry.project(&self.policy).compile()?
            }
        };
        Ok(WorkerSubscription {
            request,
            routing,
            timer_interval,
            hello: timeout("hello", self.hello_ns)?,
            idle: timeout("idle", self.idle_ns)?,
            rpc: timeout("rpc", self.rpc_ns)?,
            retry_attempts: u64::try_from(self.retry_attempts)?,
            reconnect: Backoff::new(self.reconnect_ns.0, self.reconnect_ns.1)
                .context("reconnect delays")?,
            retry: Backoff::new(self.retry_ns.0, self.retry_ns.1).context("retry delays")?,
        })
    }
}

/// Select exactly one source of filters. Explicit settings supersede inference.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Selection {
    /// Leave all three kinds unrestricted.
    #[default]
    Unrestricted,
    /// Derive filters from the registered task names and versions.
    Automatic,
    /// Use caller-provided filters, including an explicitly unrestricted set.
    Explicit(Filters),
}

/// Named filters and explicit exclusions. An empty list without exclusion
/// accepts all work of that kind.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Filters {
    /// Names and optional task version lists.
    pub named: WorkItemFilters,
    /// Refuse every orchestration.
    pub reject_orchestrations: bool,
    /// Refuse every activity.
    pub reject_activities: bool,
    /// Refuse every entity batch.
    pub reject_entities: bool,
}

/// Validated local selection with deterministic wire encoding.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Routing(Filters);

// Go's strings.ToLower maps each rune separately, unlike str::to_lowercase.
pub(crate) fn lower(value: &str) -> String {
    value
        .chars()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect()
}

// Go's strings.EqualFold.
pub(crate) fn equal(left: &str, right: &str) -> bool {
    if left.is_ascii() && right.is_ascii() {
        return left.eq_ignore_ascii_case(right);
    }
    left.chars().map(fold).eq(right.chars().map(fold))
}

// One rune for each orbit of unicode.SimpleFold in the pinned Go 1.26, which has
// Unicode 15. Rust 1.100 has Unicode 18. Compared for every code point: lowercase
// gives the same orbits, except for these runes.
fn fold(c: char) -> char {
    match c {
        // Go folds these to a letter that lowercase does not reach.
        '\u{17f}' => 's',
        '\u{b5}' => '\u{3bc}',
        '\u{345}' | '\u{1fbe}' => '\u{3b9}',
        '\u{3d0}' => '\u{3b2}',
        '\u{3f5}' => '\u{3b5}',
        '\u{3d1}' => '\u{3b8}',
        '\u{3f0}' => '\u{3ba}',
        '\u{3d6}' => '\u{3c0}',
        '\u{3f1}' => '\u{3c1}',
        '\u{3c2}' => '\u{3c3}',
        '\u{3d5}' => '\u{3c6}',
        '\u{1c80}' => '\u{432}',
        '\u{1c81}' => '\u{434}',
        '\u{1c82}' => '\u{43e}',
        '\u{1c83}' => '\u{441}',
        '\u{1c84}' | '\u{1c85}' => '\u{442}',
        '\u{1c86}' => '\u{44a}',
        '\u{1c87}' => '\u{463}',
        '\u{1c88}' => '\u{a64b}',
        '\u{1e9b}' => '\u{1e61}',
        // Go does not fold the dotted I, or a letter newer than Unicode 15.
        '\u{130}'
        | '\u{1c89}'
        | '\u{a7cb}'..='\u{a7cf}'
        | '\u{a7d2}'..='\u{a7d5}'
        | '\u{a7da}'..='\u{a7e2}'
        | '\u{ab6c}'..='\u{ab6d}'
        | '\u{10d50}'..='\u{10d65}'
        | '\u{16ea0}'..='\u{16eb8}'
        | '\u{1df40}'..='\u{1df7e}' => c,
        _ => c.to_lowercase().next().unwrap_or(c),
    }
}

fn normalize_tasks<'a>(
    kind: &str,
    reject: bool,
    tasks: impl Iterator<Item = (&'a str, &'a mut Vec<String>)>,
) -> Result<()> {
    let mut names = HashSet::new();
    for (name, versions) in tasks {
        ensure!(!reject, "{kind} filters conflict with rejection");
        ensure!(!name.is_empty(), "{kind} filter name cannot be empty");
        ensure!(
            names.insert(lower(name)),
            "duplicate {kind} filter {name:?}"
        );
        versions.sort_unstable();
    }
    Ok(())
}

impl Filters {
    /// Normalize and validate named filters for local and service use.
    ///
    /// # Errors
    /// Rejects empty or duplicate names and names combined with rejection.
    pub fn compile(mut self) -> Result<Routing> {
        let WorkItemFilters {
            orchestrations,
            activities,
            entities,
        } = &mut self.named;
        normalize_tasks(
            "orchestration",
            self.reject_orchestrations,
            orchestrations
                .iter_mut()
                .map(|f| (f.name.as_str(), &mut f.versions)),
        )?;
        normalize_tasks(
            "activity",
            self.reject_activities,
            activities
                .iter_mut()
                .map(|f| (f.name.as_str(), &mut f.versions)),
        )?;
        orchestrations.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        activities.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        ensure!(
            !self.reject_entities || entities.is_empty(),
            "entity filters conflict with rejection"
        );
        for entity in entities.iter_mut() {
            entity.name = lower_invariant(entity.name.trim());
            ensure!(
                !entity.name.is_empty(),
                "entity filter name cannot be empty"
            );
        }
        entities.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        ensure!(
            !entities.windows(2).any(|w| w[0] == w[1]),
            "duplicate entity filter"
        );
        Ok(Routing(self))
    }
}

fn accepts(name: &str, version: &str, candidate: &str, versions: &[String]) -> bool {
    equal(name, candidate) && (versions.is_empty() || versions.iter().any(|v| equal(v, version)))
}

impl Routing {
    /// Check an orchestration before processing its history.
    #[must_use]
    pub fn orchestration(&self, name: &str, version: &str) -> bool {
        let tasks = &self.0.named.orchestrations;
        !self.0.reject_orchestrations
            && (tasks.is_empty()
                || tasks
                    .iter()
                    .any(|f| accepts(name, version, &f.name, &f.versions)))
    }

    /// Check an activity before resolving its payload.
    #[must_use]
    pub fn activity(&self, name: &str, version: &str) -> bool {
        let tasks = &self.0.named.activities;
        !self.0.reject_activities
            && (tasks.is_empty()
                || tasks
                    .iter()
                    .any(|f| accepts(name, version, &f.name, &f.versions)))
    }

    /// Check an entity name using invariant casing.
    #[must_use]
    pub fn entity(&self, name: &str) -> bool {
        let entities = &self.0.named.entities;
        !self.0.reject_entities
            && (entities.is_empty() || {
                let normalized = lower_invariant(name);
                entities
                    .binary_search_by(|f| f.name.cmp(&normalized))
                    .is_ok()
            })
    }

    /// Omit the entire message if any kind must remain unrestricted.
    #[must_use]
    pub fn wire(&self) -> Option<WorkItemFilters> {
        let filters = &self.0;
        let named = &filters.named;
        if (!filters.reject_orchestrations && named.orchestrations.is_empty())
            || (!filters.reject_activities && named.activities.is_empty())
            || (!filters.reject_entities && named.entities.is_empty())
        {
            return None;
        }
        let mut wire = named.clone();
        if filters.reject_orchestrations {
            wire.orchestrations
                .push(OrchestrationFilter::new(REJECT_ALL, &[]));
        }
        if filters.reject_activities {
            wire.activities.push(ActivityFilter::new(REJECT_ALL, &[]));
        }
        if filters.reject_entities {
            wire.entities.push(EntityFilter {
                name: REJECT_ALL.into(),
            });
        }
        Some(wire)
    }
}

/// Version bounds and per-kind exceptions for automatic work selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionPolicy {
    pub(crate) strategy: VersionMatch,
    pub(crate) worker: String,
    pub(crate) default_version: String,
    pub(crate) orchestrations: HashSet<String>,
    pub(crate) activities: HashSet<String>,
}

impl Default for VersionPolicy {
    fn default() -> Self {
        Self::new(VersionMatch::Any, "", "")
    }
}

fn allow(kind: &str, names: &[&str], allowed: &mut HashSet<String>) -> Result<()> {
    ensure!(
        names.iter().all(|n| !n.trim().is_empty()),
        "blank unversioned {kind} name"
    );
    allowed.extend(names.iter().map(|name| lower(name.trim())));
    Ok(())
}

impl VersionPolicy {
    /// Use an empty string for an unversioned worker or absent default.
    #[must_use]
    pub fn new(strategy: VersionMatch, worker: &str, default_version: &str) -> Self {
        Self {
            strategy,
            worker: worker.into(),
            default_version: default_version.into(),
            orchestrations: HashSet::new(),
            activities: HashSet::new(),
        }
    }

    /// Admit registered unversioned orchestrations under strict matching.
    ///
    /// # Errors
    /// Rejects blank names without changing the policy.
    pub fn allow_orchestrations(&mut self, names: &[&str]) -> Result<()> {
        allow("orchestrator", names, &mut self.orchestrations)
    }

    /// Admit registered unversioned activities under strict matching.
    ///
    /// # Errors
    /// Rejects blank names without changing the policy.
    pub fn allow_activities(&mut self, names: &[&str]) -> Result<()> {
        allow("activity", names, &mut self.activities)
    }

    fn versions(&self, registered: &BTreeMap<String, &str>, allowed: bool) -> Option<Vec<String>> {
        let unversioned = registered.contains_key("");
        if self.strategy == VersionMatch::Strict {
            if allowed && unversioned {
                let mut result = vec![String::new()];
                if !self.worker.is_empty() && registered.contains_key(&lower(&self.worker)) {
                    result.push(self.worker.clone());
                }
                return Some(result);
            }
            return Some(vec![self.worker.clone()]);
        }
        let bounded = self.strategy == VersionMatch::CurrentOrOlder;
        let within = |version: &str| !compare_task_versions(version, &self.worker).is_gt();
        let mut versions: Vec<String> = registered
            .values()
            .copied()
            .filter(|v| !v.is_empty() && (!bounded || within(v)))
            .map(str::to_owned)
            .collect();
        if bounded && unversioned && registered.len() == 1 {
            for v in [&self.worker, &self.default_version] {
                if !v.is_empty() && within(v) && !versions.iter().any(|s| equal(s, v)) {
                    versions.push(v.clone());
                }
            }
            versions.sort_by_cached_key(|v| lower(v));
        }
        if unversioned && (bounded || !versions.is_empty()) {
            versions.insert(0, String::new());
        }
        (!bounded || !versions.is_empty()).then_some(versions)
    }
}

/// Borrowed registry snapshot. Each task entry is a name and version pair.
/// Use an empty version for a legacy handler and `*` for a wildcard name.
#[derive(Clone, Copy, Debug, Default)]
pub struct Registry<'a> {
    /// Registered orchestrators.
    pub orchestrations: &'a [(&'a str, &'a str)],
    /// Registered activities.
    pub activities: &'a [(&'a str, &'a str)],
    /// Registered entity names.
    pub entities: &'a [&'a str],
}

fn project_tasks<T>(
    tasks: &[(&str, &str)],
    policy: &VersionPolicy,
    allowed: &HashSet<String>,
    make: impl Fn(String, Vec<String>) -> T,
) -> (Vec<T>, bool) {
    let mut groups = BTreeMap::new();
    for &(name, version) in tasks {
        if name == "*" {
            return (Vec::new(), false);
        }
        let (_, versions) = groups
            .entry(lower(name))
            .or_insert_with(|| (name, BTreeMap::new()));
        versions.insert(lower(version), version);
    }
    let filters: Vec<_> = groups
        .into_iter()
        .filter_map(|(key, (name, versions))| {
            let selected = policy.versions(&versions, allowed.contains(&key))?;
            Some(make(name.into(), selected))
        })
        .collect();
    let reject = filters.is_empty();
    (filters, reject)
}

fn validate_registered<'a>(
    kind: &str,
    registered: impl Iterator<Item = &'a str>,
    selected: impl Iterator<Item = &'a str>,
    normalize: fn(&str) -> String,
) -> Result<()> {
    let mut names = HashSet::new();
    for name in registered {
        if name == "*" {
            return Ok(());
        }
        names.insert(normalize(name));
    }
    if !names.is_empty() {
        for name in selected {
            ensure!(
                names.contains(&normalize(name)),
                "{kind} work-item filter {name:?} is not registered"
            );
        }
    }
    Ok(())
}

impl Registry<'_> {
    /// Project registrations for inspection before strict validation. Use
    /// [WorkerOptions::prepare] to enforce registration checks before subscribing.
    #[must_use]
    pub fn project(&self, policy: &VersionPolicy) -> Filters {
        let (orchestrations, reject_orchestrations) = project_tasks(
            self.orchestrations,
            policy,
            &policy.orchestrations,
            |name, versions| OrchestrationFilter { name, versions },
        );
        let (activities, reject_activities) = project_tasks(
            self.activities,
            policy,
            &policy.activities,
            |name, versions| ActivityFilter { name, versions },
        );
        let entities = if self.entities.contains(&"*") {
            Vec::new()
        } else {
            self.entities
                .iter()
                .map(|name| EntityFilter {
                    name: (*name).into(),
                })
                .collect()
        };
        Filters {
            named: WorkItemFilters {
                orchestrations,
                activities,
                entities,
            },
            reject_orchestrations,
            reject_activities,
            reject_entities: self.entities.is_empty(),
        }
    }

    fn validate_strict(&self, policy: &VersionPolicy) -> Result<()> {
        if policy.strategy != VersionMatch::Strict {
            return Ok(());
        }
        let target = lower(&policy.worker);
        for (kind, tasks) in [
            ("orchestrator", self.orchestrations),
            ("activity", self.activities),
        ] {
            if tasks.iter().any(|&(name, _)| name == "*") {
                continue;
            }
            let mut matches = BTreeMap::new();
            for &(name, version) in tasks {
                if !version.is_empty() {
                    *matches.entry(lower(name)).or_insert(false) |= lower(version) == target;
                }
            }
            for (name, found) in matches {
                ensure!(
                    found,
                    "{kind} {name:?} has no registration for strict worker version {:?}",
                    policy.worker
                );
            }
        }
        Ok(())
    }

    fn validate_names(&self, filters: &WorkItemFilters) -> Result<()> {
        validate_registered(
            "orchestration",
            self.orchestrations.iter().map(|t| t.0),
            filters.orchestrations.iter().map(|f| f.name.as_str()),
            lower,
        )?;
        validate_registered(
            "activity",
            self.activities.iter().map(|t| t.0),
            filters.activities.iter().map(|f| f.name.as_str()),
            lower,
        )?;
        validate_registered(
            "entity",
            self.entities.iter().copied(),
            filters.entities.iter().map(|f| f.name.as_str()),
            lower_invariant,
        )
    }
}
