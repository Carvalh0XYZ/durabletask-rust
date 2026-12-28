//! Python JSON fixtures for recursive sets, tuple members and best-effort decoding.
use anyhow::Result;
use durabletask::python_codec::{
    CanonicalSet, DEFAULT_DATA_CONVERTER as JSON, DataConverter, Decoded, JsonDataConverter,
    canonical_set, from_json, to_json,
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Node {
    name: String,
    children: CanonicalSet<Node>,
}

fn node<const N: usize>(name: &str, children: [Node; N]) -> Node {
    Node {
        name: name.into(),
        children: CanonicalSet(children.into()),
    }
}

#[test]
fn recursive_set_children_round_trip_in_canonical_wire_order() -> Result<()> {
    let root = node(
        "root",
        [node("branch", [node("leaf", [])]), node("other", [])],
    );
    // Only objects inside sets have sorted fields. The empty array sorts before
    // the array containing a record, despite "branch" preceding "other" by name.
    let wire = concat!(
        r#"{"name": "root", "children": [{"children": [], "name": "other"}, "#,
        r#"{"children": [{"children": [], "name": "leaf"}], "name": "branch"}]}"#
    );
    assert_eq!(JSON.serialize(Some(&root))?.as_deref(), Some(wire));
    let decoded: Decoded<Node> = JSON.deserialize(Some(wire))?;
    let restored = decoded.into_typed()?.expect("present tree");
    assert_eq!(restored, root);
    assert_eq!(JSON.serialize(Some(&restored))?.as_deref(), Some(wire));
    Ok(())
}

#[test]
fn default_json_converter_handles_nullable_tuples_and_nested_sets() -> Result<()> {
    let converter: JsonDataConverter = JSON;
    type Groups = CanonicalSet<(i32, Option<CanonicalSet<String>>)>;
    let input = r#"[[2, null], [10, ["b", "a", "b"]], [10, ["a", "b"]]]"#;
    let expected = CanonicalSet(
        [
            (2, None),
            (
                10,
                Some(CanonicalSet(["a".to_owned(), "b".to_owned()].into())),
            ),
        ]
        .into(),
    );
    let parsed: Decoded<Groups> = converter.coerce(serde_json::from_str(input)?)?;
    let decoded: Decoded<Groups> = converter.deserialize(Some(input))?;
    for result in [parsed, decoded] {
        let groups = result.into_typed()?.expect("present groups");
        assert_eq!(groups, expected);
        assert_eq!(
            converter.serialize(Some(&groups))?.as_deref(),
            Some(r#"[[10, ["a", "b"]], [2, null]]"#)
        );
    }
    Ok(())
}

#[test]
fn failed_tuple_member_preserves_the_entire_recorded_array() -> Result<()> {
    type Pairs = CanonicalSet<(i32, Option<String>)>;
    let input = r#"[[2, "x"], [1, null], [2, "x"], [3, false]]"#;
    let decoded: Decoded<Pairs> = JSON.deserialize(Some(input))?;
    let Decoded::Raw { value, error } = decoded else {
        panic!("expected unmodified history after a late type mismatch")
    };
    assert_eq!(to_json(&value)?, input);
    assert!(error.downcast_ref::<serde_json::Error>().is_some());
    assert!(from_json::<Pairs>(input).is_err());
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Choice {
    First { x: i32 },
    Second { y: i32 },
}

#[test]
fn unmatched_union_preserves_the_original_object() -> Result<()> {
    let decoded: Decoded<Choice> = JSON.coerce(json!({"z": 1}))?;
    let Decoded::Raw { value, .. } = decoded else {
        panic!("unexpected union member")
    };
    assert_eq!(value, json!({"z": 1}));
    Ok(())
}

#[test]
fn undiscriminated_fields_can_replay_as_json_without_guessing_a_variant() -> Result<()> {
    #[derive(Serialize, Deserialize)]
    struct Envelope<T> {
        val: T,
    }
    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum Member {
        A { a: i32 },
        B { b: i32 },
    }
    // Select a raw field at the read boundary. A typed untagged enum would
    // select the first matching variant and could drop unknown fields.
    let encoded = JSON.serialize(Some(&Envelope {
        val: Member::A { a: 1 },
    }))?;
    assert_eq!(encoded.as_deref(), Some(r#"{"val": {"a": 1}}"#));
    for (wire, expected) in [
        (encoded.as_deref(), json!({"a": 1})),
        (
            Some(r#"{"val": {"a": 1, "b": 2}}"#),
            json!({"a": 1, "b": 2}),
        ),
    ] {
        let read: Decoded<Envelope<Value>> = JSON.deserialize(wire)?;
        let envelope = read.into_typed()?.expect("present envelope");
        assert_eq!(envelope.val, expected);
        assert_eq!(JSON.serialize(Some(&envelope))?.as_deref(), wire);
    }
    Ok(())
}

#[test]
fn escaped_pairs_sort_by_decoded_scalar_inside_sets() -> Result<()> {
    #[derive(Deserialize, Serialize)]
    struct Names {
        #[serde(rename = "😀")]
        face: i32,
        #[serde(rename = "\u{e000}")]
        private: i32,
    }
    let wire = r#"{"\ud83d\ude00": 1, "\ue000": 2}"#;
    let names = from_json::<Names>(wire)?.expect("present names");
    assert_eq!(
        to_json(&canonical_set([&names])?)?,
        r#"[{"\ue000": 2, "\ud83d\ude00": 1}]"#
    );
    assert_eq!(to_json(&names)?, wire);
    Ok(())
}

#[test]
fn set_normalization_retains_member_and_map_key_errors() {
    struct Unsupported;
    impl Serialize for Unsupported {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unsupported object"))
        }
    }
    let invalid_key = BTreeMap::from([((1, 2), 1)]);
    for (error, cause) in [
        (
            canonical_set([Unsupported]).unwrap_err(),
            "unsupported object",
        ),
        (
            canonical_set([invalid_key]).unwrap_err(),
            "key must be a string",
        ),
    ] {
        assert!(
            error
                .to_string()
                .contains("cannot deterministically serialize set")
        );
        let source = error.root_cause().downcast_ref::<serde_json::Error>();
        assert!(
            source
                .expect("original JSON error")
                .to_string()
                .contains(cause)
        );
    }
}
