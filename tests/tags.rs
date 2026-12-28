// Go api/context_test.go, api/management_test.go and internal/{contextprop,tagcodec}.
use durabletask::{context_fields, user_tags, wire::CreateInstanceRequest};
use std::collections::HashMap;
type Tags = HashMap<String, String>;
fn tags(values: &[(&str, &str)]) -> Tags {
    values
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn merge_tags() {
    let mut req = CreateInstanceRequest {
        tags: tags(&[("existing", "value")]),
        ..Default::default()
    };
    req.add_tags(&tags(&[("team", "durable")])).unwrap();
    let expected = tags(&[
        ("existing", "value"),
        ("team", "durable"),
        ("__durabletask.context.encoding", "1"),
    ]);
    assert_eq!(req.tags, expected);
    for key in ["__durabletask.context.name", "__durabletask.tags.name", ""] {
        assert!(
            req.add_tags(&tags(&[("team", "other"), (key, "invalid")]))
                .is_err()
        );
        assert_eq!(req.tags, expected);
    }
}

#[test]
fn reserved_fields() {
    let mut req = CreateInstanceRequest::default();
    assert!(
        req.add_context_fields(&tags(&[(
            "__durabletask.context.orchestration_version",
            "spoofed"
        )]))
        .is_err()
    );
    assert!(req.tags.is_empty());
}

#[test]
fn unmarked() {
    let legacy = tags(&[
        ("traceparent", "00-abc-def-01"),
        ("tenant", "contoso"),
        ("__durabletask.tags.owner", "user tag"),
        ("__durabletask.context.reserved", "metadata"),
        ("__durabletask.context.field.scope", "namespaced"),
    ]);
    assert_eq!(
        context_fields(&legacy),
        tags(&[
            ("traceparent", "00-abc-def-01"),
            ("tenant", "contoso"),
            ("scope", "namespaced")
        ])
    );
}

#[test]
fn caller_data() {
    let marker = ("__durabletask.context.encoding", "1");
    let field = "__durabletask.context.field.tenant";
    let mut req = CreateInstanceRequest::default();
    assert!(req.tags.is_empty());
    for (mut fields, mut labels, expected) in [
        (Tags::new(), Tags::new(), Tags::new()),
        (
            Tags::new(),
            tags(&[("tenant", "")]),
            tags(&[marker, ("tenant", "")]),
        ),
        (
            tags(&[("tenant", "")]),
            Tags::new(),
            tags(&[marker, (field, "")]),
        ),
        (
            tags(&[("tenant", "context")]),
            tags(&[("tenant", "user")]),
            tags(&[marker, (field, "context"), ("tenant", "user")]),
        ),
    ] {
        req.tags.clear();
        req.add_context_fields(&fields).unwrap();
        req.add_tags(&labels).unwrap();
        let mut decoded = context_fields(&req.tags);
        assert_eq!(decoded, fields);
        assert_eq!(user_tags(&req.tags), labels);
        decoded.insert("tenant".into(), "decoded mutation".into());
        fields.clear();
        labels.clear();
        assert_eq!(req.tags, expected);
    }
}
