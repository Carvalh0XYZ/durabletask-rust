//! Pairwise task version comparison from durabletask-go/internal/helpers/versioning.go.

use std::cmp::Ordering;

/// Compare a task version with a target version using the Go SDK rules.
///
/// Trim both names. If both have two to four nonnegative integer components,
/// compare them numerically, with a shorter matching prefix first. Otherwise
/// compare lowercase text. Empty versions precede all nonempty versions.
///
/// Mixed numeric and textual pairs can violate transitivity. Use this for
/// individual version checks and avoid sorting mixed lists with it.
///
/// # Examples
///
/// ```
/// use durabletask::version_compare::compare_task_versions;
/// use std::cmp::Ordering;
///
/// assert_eq!(compare_task_versions("1.2", "1.10"), Ordering::Less);
/// assert_eq!(compare_task_versions("2.0.0", "2.0"), Ordering::Greater);
/// ```
#[must_use]
pub fn compare_task_versions(left: &str, right: &str) -> Ordering {
    let (left, right) = (left.trim(), right.trim());
    if left.is_empty() || right.is_empty() {
        return left.cmp(right);
    }
    if let (Some(a), Some(b)) = (numeric_version(left), numeric_version(right)) {
        return a.cmp(&b);
    }

    // Go strings.ToLower maps each rune independently, including dotted I and sigma.
    let lower = |c: char| c.to_lowercase().next().unwrap_or(c);
    left.chars().map(lower).cmp(right.chars().map(lower))
}

fn numeric_version(version: &str) -> Option<[i64; 4]> {
    // Go uses -1 for each missing component, which sorts before an explicit zero.
    let mut values = [-1; 4];
    for (index, part) in version.split('.').enumerate() {
        let slot = values.get_mut(index)?;
        *slot = part.parse::<i64>().ok().filter(|value| *value >= 0)?;
    }
    (values[1] >= 0).then_some(values)
}
