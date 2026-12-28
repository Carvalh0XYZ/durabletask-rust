// Ported from Microsoft's api/entity_test.go, api/orchestration_test.go,
// internal/helpers/casing_test.go and test_entity_id_parsing.py. See licenses/.
use durabletask::{EntityId, reuse_policy, start_request, wire::OrchestrationStatus as Status};
use std::{
    collections::{HashMap, HashSet},
    hash::{DefaultHasher, Hash, Hasher},
};

#[test]
fn compact_id() {
    assert_eq!(
        EntityId::new("Counter", "myCounter").unwrap().to_string(),
        "@counter@myCounter"
    );
}

#[test]
fn entity_json() {
    let id = EntityId::new("Counter", "Key@Part").unwrap();
    let json = serde_json::to_string(&id).unwrap();
    assert_eq!(json, r#""@counter@Key@Part""#);
    assert_eq!(serde_json::from_str::<EntityId>(&json).unwrap(), id);
    for value in [
        "null",
        r#"{"Name":"counter","Key":"key"}"#,
        r#""counter@key""#,
        r#""@@key""#,
    ] {
        assert!(serde_json::from_str::<EntityId>(value).is_err(), "{value}");
    }
}

#[test]
fn parse_go() {
    for (text, name, key) in [
        ("@counter@key1", "counter", "key1"),
        ("@entity@", "entity", ""),
    ] {
        let id = text.parse::<EntityId>().unwrap();
        assert_eq!((id.name(), id.key()), (name, key));
    }
    for raw in ["@@key1", "no-at-sign", "@onlyone"] {
        assert!(raw.parse::<EntityId>().is_err());
    }
}

#[test]
fn invalid_names() {
    for name in ["", "bad@name"] {
        assert!(EntityId::new(name, "key").is_err());
    }
}

#[test]
fn fuzz_seeds() {
    for (name, key) in [("Counter", "key"), ("name", "key@with@separators")] {
        let id = EntityId::new(name, key).unwrap();
        assert_eq!(id.to_string().parse::<EntityId>().unwrap(), id);
    }
}

#[test]
fn invariant_case() {
    for (name, expected) in [
        ("Counter", "counter"),
        ("COUNTER", "counter"),
        ("counter", "counter"),
        ("", ""),
        ("Ünïcode", "ünïcode"),
        ("STRASSE", "strasse"),
        ("ΣIGMA", "σigma"),
        ("Ⅻ", "ⅻ"),
        ("ĸ", "ĸ"),
        ("ǅ", "ǆ"),
        ("K", "k"),
        ("İstanbul", "İstanbul"),
        ("İ", "İ"),
        ("ı", "ı"),
        ("AİB", "aİb"),
    ] {
        assert_eq!(durabletask::lower_invariant(name), expected);
    }
}

#[test]
fn python_parse() {
    let id = EntityId::parse_python("@MyEntity@TestInstance").unwrap();
    assert_eq!((id.name(), id.key()), ("myentity", "TestInstance"));
    assert_eq!(id.to_string(), "@myentity@TestInstance");
}

#[test]
fn python_invalid() {
    for raw in [
        "",
        "invalidEntityId",
        "@",
        "@@",
        "@invalid@",
        "@@invalid",
        "invalid@symbolplacement",
        "invalid@symbol@placement",
        "@name@a@b",
    ] {
        assert!(EntityId::parse_python(raw).is_err(), "{raw}");
    }
}

fn py(name: &str, key: &str) -> EntityId {
    EntityId::python(name, key).unwrap()
}

#[test]
fn python_equality() {
    let hash = |id: EntityId| {
        let mut h = DefaultHasher::new();
        id.hash(&mut h);
        h.finish()
    };
    let id = py("MyEntity", "instance1");
    assert_eq!(id, py("myentity", "instance1"));
    let digest = hash(id);
    assert_eq!(digest, hash(py("myentity", "instance1")));
    assert_ne!(digest, hash(py("myentity", "instance2")));
    assert_ne!(digest, hash(py("other", "instance1")));
}

#[test]
fn python_collections() {
    let set = HashSet::from([
        py("MyEntity", "key1"),
        py("myentity", "key1"),
        py("myentity", "key2"),
    ]);
    assert_eq!(set.len(), 2);
    for key in ["key1", "key2"] {
        assert!(set.contains(&py("myentity", key)));
    }
    let mut map = HashMap::from([(py("Counter", "key1"), "value1")]);
    assert_eq!(map[&py("counter", "key1")], "value1");
    map.insert(py("counter", "key1"), "value2");
    assert_eq!(map.len(), 1);
    assert_eq!(map[&py("Counter", "key1")], "value2");
}

#[test]
fn workflow_ids() {
    assert!(start_request("@counter@key", "work", None, None).is_err());
    let req = start_request("my-instance", "work", None, None).unwrap();
    assert_eq!(req.instance_id, "my-instance");
    assert_eq!((req.input, req.version), (None, None));
}

#[test]
fn reuse() {
    assert!(
        reuse_policy(&[99])
            .unwrap_err()
            .to_string()
            .contains("invalid orchestration dedupe status")
    );
    assert!(reuse_policy(&[Status::ContinuedAsNew as i32]).is_err());
    let stable = [0, 1, 3, 4, 5, 6, 7];
    assert_eq!(reuse_policy(&[]).unwrap().replaceable_status, stable);
    assert_eq!(
        reuse_policy(&[0, 0]).unwrap().replaceable_status,
        &stable[1..]
    );
    assert!(reuse_policy(&stable).unwrap().replaceable_status.is_empty());
}

#[test]
fn metadata_state() {
    use durabletask::{EntityState, wire::EntityMetadata};
    let mut m = EntityMetadata::default();
    assert_eq!(m.read_state(false).unwrap(), EntityState::Excluded);
    assert_eq!(m.read_state(true).unwrap(), EntityState::Absent);
    m.serialized_state = Some("42".into());
    assert_eq!(m.read_state(true).unwrap(), EntityState::Value(42.into()));
}

#[test]
fn status() {
    for code in 0..=7 {
        let state = Status::try_from(code).unwrap();
        assert_eq!(state.is_complete(), matches!(code, 1 | 3 | 4 | 5));
        assert_eq!(state.is_running(), matches!(code, 0 | 2 | 6 | 7));
    }
}

#[test]
fn recursive() {
    for flag in [true, false] {
        assert_eq!(
            durabletask::terminate_request("abc", None, flag).recursive,
            flag
        );
        assert_eq!(durabletask::purge_request("abc", flag).recursive, flag);
    }
}

#[test]
fn status_json() {
    use durabletask::Metadata;
    for code in [1, 7, 99] {
        let data = Metadata {
            id: "abc".into(),
            status: code,
        };
        let json = serde_json::to_string(&data).unwrap();
        if code == 1 {
            assert!(json.contains(r#""status":"COMPLETED""#));
        }
        assert_eq!(serde_json::from_str::<Metadata>(&json).unwrap(), data);
    }
    let parse = |s: &str| {
        serde_json::from_value::<Metadata>(
            serde_json::json!({"id":"abc","name":"n","status":s,"createdAt":"2024-01-01T00:00:00Z","lastUpdatedAt":"2024-01-01T00:00:00Z"}),
        )
    };
    for invalid in ["Completed", "", "BOGUS", "1.5", "99999999999"] {
        assert!(parse(invalid).unwrap_err().to_string().contains("status"));
    }
    assert_eq!(parse("0").unwrap().status, 0);
    assert_eq!(parse("1").unwrap().status, 1);
}
