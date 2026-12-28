// Microsoft durabletask-python tests/durabletask/test_orchestration_state.py.
use durabletask::wire::OrchestrationState;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Deserialize, PartialEq)]
struct Payload<'a> {
    message: &'a str,
    count: u32,
}

#[test]
fn missing_payloads_remain_absent() {
    let state = OrchestrationState::default();
    assert_eq!(state.decode_output::<Value>().unwrap(), None);
    assert_eq!(state.decode_output::<Payload>().unwrap(), None);
    assert_eq!(state.decode_input::<Payload>().unwrap(), None);
    assert_eq!(state.decode_custom_status::<Payload>().unwrap(), None);
}

#[test]
fn typed_payloads_preserve_each_field() {
    let state = OrchestrationState {
        input: Some(r#"{"message":"in","count":1}"#.into()),
        output: Some(r#"{"message":"hi","count":2}"#.into()),
        custom_status: Some(r#"{"message":"s","count":9}"#.into()),
        ..Default::default()
    };
    assert_eq!(
        state.decode_input().unwrap(),
        Some(Payload {
            message: "in",
            count: 1
        })
    );
    assert_eq!(
        state.decode_output().unwrap(),
        Some(Payload {
            message: "hi",
            count: 2
        })
    );
    assert_eq!(
        state.decode_custom_status().unwrap(),
        Some(Payload {
            message: "s",
            count: 9
        })
    );
    assert_eq!(
        state.decode_output::<Value>().unwrap(),
        Some(json!({"message":"hi","count":2}))
    );
}

#[test]
fn decode_primitive_and_raw_status() {
    let state = OrchestrationState {
        output: Some("42".into()),
        custom_status: Some(r#"{"phase":"step1"}"#.into()),
        ..Default::default()
    };
    assert_eq!(state.decode_output::<i32>().unwrap(), Some(42));
    assert_eq!(
        state.decode_custom_status::<Value>().unwrap(),
        Some(json!({"phase":"step1"}))
    );
    assert!(state.decode_custom_status::<Payload>().is_err());
}

#[test]
fn custom_decoder_and_malformed_json() {
    #[derive(Deserialize)]
    struct Money {
        amount: u32,
    }
    #[derive(Deserialize)]
    #[serde(from = "Money")]
    struct Amount(u32);
    impl From<Money> for Amount {
        fn from(m: Money) -> Self {
            Self(m.amount)
        }
    }
    let mut state = OrchestrationState {
        output: Some(r#"{"amount":50}"#.into()),
        ..Default::default()
    };
    assert_eq!(state.decode_output::<Amount>().unwrap().unwrap().0, 50);
    state.output = Some("{".into());
    assert!(state.decode_output::<Amount>().is_err());
}
