// Port of durabletask-python/tests/durabletask/test_work_item_filters.py.
use durabletask::{
    VersionMatch,
    wire::{ActivityFilter, EntityFilter, OrchestrationFilter, WorkItemFilters},
};
use prost::Message;

fn round_trip(filters: WorkItemFilters) -> WorkItemFilters {
    WorkItemFilters::decode(filters.encode_to_vec().as_slice()).unwrap()
}

#[test]
fn ordered_versions_survive_serialization() {
    for (name, versions) in [
        ("MyOrch", &[][..]),
        ("MyOrch", &["1.0", "2.0"][..]),
        ("Orch1", &["1.0", "2.0"][..]),
    ] {
        let f = round_trip(WorkItemFilters {
            orchestrations: vec![OrchestrationFilter::new(name, versions)],
            ..Default::default()
        });
        assert_eq!(f.orchestrations.len(), 1);
        assert_eq!(f.orchestrations[0].name, name);
        assert_eq!(f.orchestrations[0].versions, versions);
    }
    for versions in [&[][..], &["3.0"][..]] {
        let a = ActivityFilter::new("MyActivity", versions);
        assert_eq!(a.name, "MyActivity");
        assert_eq!(a.versions, versions);
    }
    let f = round_trip(WorkItemFilters {
        activities: vec![
            ActivityFilter::new("Act1", &["3.0"]),
            ActivityFilter::new("Act2", &[]),
        ],
        ..Default::default()
    });
    assert_eq!(f.activities.len(), 2);
    assert_eq!(f.activities[0].name, "Act1");
    assert_eq!(f.activities[0].versions, ["3.0"]);
    assert_eq!(f.activities[1].name, "Act2");
    assert!(f.activities[1].versions.is_empty());
}

#[test]
fn entity_names_validate_before_normalization() {
    assert_eq!(EntityFilter::new("myentity").unwrap().name, "myentity");
    assert!(EntityFilter::new("").is_err());
    assert!(EntityFilter::new("bad@name").is_err());
    for name in ["counter", "Counter"] {
        let f = round_trip(WorkItemFilters {
            entities: vec![EntityFilter::new(name).unwrap()],
            ..Default::default()
        });
        assert_eq!(f.entities.len(), 1);
        assert_eq!(f.entities[0].name, "counter");
    }
}

#[test]
fn distinct_work_kinds_keep_their_registrations() {
    for (o, a, e, v) in [
        ("Orch1", "Act1", "ent1", &[][..]),
        ("O", "A", "e", &["1"][..]),
    ] {
        let f = round_trip(WorkItemFilters {
            orchestrations: vec![OrchestrationFilter::new(o, v)],
            activities: vec![ActivityFilter::new(a, &[])],
            entities: vec![EntityFilter::new(e).unwrap()],
        });
        assert_eq!(f.orchestrations.len(), 1);
        assert_eq!(f.orchestrations[0].name, o);
        assert_eq!(f.orchestrations[0].versions, v);
        assert_eq!(f.activities.len(), 1);
        assert_eq!(f.activities[0].name, a);
        assert!(f.activities[0].versions.is_empty());
        assert_eq!(f.entities.len(), 1);
        assert_eq!(f.entities[0].name, e);
    }
}

#[test]
fn empty_registry_does_not_invent_work() {
    for original in [
        WorkItemFilters::default(),
        WorkItemFilters::from_registry(&[], &[], &[], None).unwrap(),
    ] {
        let f = round_trip(original);
        assert!(f.orchestrations.is_empty());
        assert!(f.activities.is_empty());
        assert!(f.entities.is_empty());
    }
}

#[test]
fn registry_names_are_scoped_per_kind() {
    let f = WorkItemFilters::from_registry(&["Orch1", "Orch2"], &["Act1"], &[], None).unwrap();
    assert_eq!(
        f.orchestrations
            .iter()
            .map(|o| o.name.as_str())
            .collect::<Vec<_>>(),
        ["Orch1", "Orch2"]
    );
    assert!(f.orchestrations.iter().all(|o| o.versions.is_empty()));
    assert_eq!(f.activities.len(), 1);
    assert_eq!(f.activities[0].name, "Act1");
    assert!(f.activities[0].versions.is_empty());
    assert!(f.entities.is_empty());
    let f = WorkItemFilters::from_registry(&[], &[], &["counter"], None).unwrap();
    assert_eq!(f.entities.len(), 1);
    assert_eq!(f.entities[0].name, "counter");
}

#[test]
fn only_strict_nonempty_versions_restrict_the_server() {
    for (rule, expected) in [
        (None, &[][..]),
        (Some((VersionMatch::Any, Some("1.0"))), &[][..]),
        (Some((VersionMatch::CurrentOrOlder, Some("1.5"))), &[][..]),
        (Some((VersionMatch::Strict, None)), &[][..]),
        (Some((VersionMatch::Strict, Some("2.0"))), &["2.0"][..]),
    ] {
        let f = WorkItemFilters::from_registry(&["Orch"], &["Act"], &[], rule).unwrap();
        assert_eq!(f.orchestrations[0].versions, expected);
        assert_eq!(f.activities[0].versions, expected);
    }
}
