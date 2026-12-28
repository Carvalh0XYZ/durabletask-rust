// Microsoft durabletask-go/task/versioning_test.go.
use durabletask::version_compare::compare_task_versions;
use std::cmp::Ordering::{Equal, Greater, Less};

#[test]
fn matches_durable_task_rules() {
    for (left, right, expected) in [
        ("", "", Equal),
        ("", "1.0", Less),
        ("1.0", "", Greater),
        ("1.2", "1.10", Less),
        ("2.0.0", "2.0", Greater),
        ("preview-A", "preview-a", Equal),
        ("preview-b", "preview-a", Greater),
    ] {
        assert_eq!(
            compare_task_versions(left, right),
            expected,
            "{left:?} vs {right:?}"
        );
    }
}

#[test]
fn numeric_comparison_requires_two_complete_numeric_versions() {
    for (left, right, expected) in [
        ("\u{2003}1.10\t", "1.2", Greater),
        ("+02.-0", "2.0", Equal),
        ("2.0.0.0", "10.0.0.0", Less),
        ("2", "10", Greater),
        ("2.0.0.0.0", "10.0.0.0", Greater),
        ("2.0.rc", "10.0.0", Greater),
        ("2..0", "10.0.0", Greater),
        ("2.0.-1", "10.0.0", Greater),
        ("2.0.9223372036854775807", "10.0.0", Less),
        ("2.0.9223372036854775808", "10.0.0", Greater),
    ] {
        assert_eq!(
            compare_task_versions(left, right),
            expected,
            "{left:?} vs {right:?}"
        );
        assert_eq!(compare_task_versions(right, left), expected.reverse());
    }
}

#[test]
fn lexical_fallback_uses_simple_unicode_lowercase() {
    assert_eq!(compare_task_versions(" \t", ""), Equal);
    assert_eq!(compare_task_versions("İ", "i"), Equal);
    assert_eq!(compare_task_versions("ΟΣ", "οσ"), Equal);
}
