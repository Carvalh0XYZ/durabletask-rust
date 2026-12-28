//! Offline checks only. The imported example excludes Azure and the runner under cfg(test).
#[path = "../examples/managed.rs"]
mod managed;

use anyhow::Result;
use durabletask::{
    Progress::{Activity, Completed, Scheduled, Timer, Waiting},
    wire::{OrchestrationState, OrchestrationStatus as Status},
};
use managed::{Plan, Proof, Sequence, parse, verify_purge};
use serde_json::json;
use std::ffi::OsString;

const HOST: &str = "https://example-uat.example-region.durabletask.io";
const HUB: &str = "dtsproof012345abcdef";
const CHECK: &str =
    "check-uat:https://example-uat.example-region.durabletask.io/dtsproof012345abcdef";
const RUN: &str =
    "isolated-private-uat:https://example-uat.example-region.durabletask.io/dtsproof012345abcdef";

fn plan(args: &[&str], host: &str, hub: &str, confirmation: &str) -> Result<Plan> {
    let args: Vec<_> = args.iter().map(OsString::from).collect();
    parse(&args, Some(host), Some(hub), Some(confirmation))
}

#[test]
fn offline_mode_has_no_execution_target_and_never_reports_managed_success() -> Result<()> {
    let Plan::Offline(report) = plan(&["--check-uat"], HOST, HUB, CHECK)? else {
        panic!("offline mode returned an execution target")
    };
    assert_eq!(report["managed_qualification"], "pending");
    assert_eq!(report["mode"], "offline");
    assert_eq!(report["managed_calls"], 0);
    assert!(report.get("passed").is_none());
    assert!(!report.to_string().contains(HOST));
    assert!(!report.to_string().contains(HUB));
    let Plan::Managed(target) = plan(&["--run-uat"], HOST, HUB, RUN)? else {
        panic!("valid isolated target refused")
    };
    assert_eq!(target.endpoint, HOST);
    assert_eq!(target.hub, HUB);
    Ok(())
}

#[test]
fn stale_environment_and_copied_offline_settings_cannot_enable_a_run() {
    for args in [
        &[][..],
        &["--run-uat", "--check-uat"],
        &["--run-uat", "extra"],
        &["--run"],
    ] {
        assert!(plan(args, HOST, HUB, RUN).is_err());
    }
    assert!(plan(&["--run-uat"], HOST, HUB, CHECK).is_err());
    assert!(plan(&["--check-uat"], HOST, HUB, RUN).is_err());
    assert!(plan(&["--run-uat"], HOST, "dtsproof012345abcdee", RUN).is_err());
    assert!(
        plan(
            &["--run-uat"],
            "https://other.region.durabletask.io",
            HUB,
            RUN
        )
        .is_err()
    );
    let run = [OsString::from("--run-uat")];
    assert!(parse(&run, None, Some(HUB), Some(RUN)).is_err());
    assert!(parse(&run, Some(HOST), None, Some(RUN)).is_err());
    assert!(parse(&run, Some(HOST), Some(HUB), None).is_err());
}

#[test]
fn matching_confirmation_cannot_override_origin_or_hub_restrictions() {
    for origin in [
        "http://example-uat.region.durabletask.io",
        "https://dashboard.durabletask.io",
        "https://host.privatelink.region.durabletask.io",
        "https://host..durabletask.io",
        "https://host-.region.durabletask.io",
        "https://user@host.region.durabletask.io",
        "https://host.region.durabletask.io:443",
        "https://host.region.durabletask.io/",
        "https://host.region.durabletask.io?extra",
        "https://host.region.durabletask.io#fragment",
        "https://host.region.durabletask.io.invalid",
        "https://host.region.durabletask.azure.us",
        "https://host.region.durabletask.io\n",
        &format!("https://{}.region.durabletask.io", "x".repeat(64)),
    ] {
        let confirmation = format!("isolated-private-uat:{origin}/{HUB}");
        assert!(plan(&["--run-uat"], origin, HUB, &confirmation).is_err());
    }
    for hub in [
        "shared",
        "dtsproof",
        "dtsproof012345ABCDEf",
        "dtsproof012345abcde/",
        "dtsproof012345abcdef0",
    ] {
        let confirmation = format!("isolated-private-uat:{HOST}/{hub}");
        assert!(plan(&["--run-uat"], HOST, hub, &confirmation).is_err());
    }
}

#[test]
fn worker_stops_on_the_first_unexpected_acknowledgement() {
    for phase in [Timer, Waiting, Completed] {
        let mut sequence = Sequence::new(phase).unwrap();
        if phase != Completed {
            assert!(sequence.observe(Scheduled));
            assert!(sequence.observe(Activity));
        }
        assert!(!sequence.observe(phase));
        assert!(sequence.finished());
    }
    let mut wrong = Sequence::new(Timer).unwrap();
    assert!(wrong.observe(Scheduled));
    assert!(!wrong.observe(Timer));
    assert!(!wrong.finished());
    let mut duplicate = Sequence::new(Waiting).unwrap();
    assert!(duplicate.observe(Scheduled));
    assert!(duplicate.observe(Activity));
    assert!(!duplicate.observe(Activity));
    assert!(!duplicate.finished());
    assert!(Sequence::new(Activity).is_err());
}

#[test]
fn cleanup_requires_the_same_execution_and_exact_terminal_result() -> Result<()> {
    let proof = Proof {
        id: "synthetic".into(),
    };
    let state = OrchestrationState {
        instance_id: proof.id.clone(),
        execution_id: Some("run-one".into()),
        name: "ManagedReceiptProof".into(),
        version: Some("1".into()),
        input: Some(json!({"operation":"receipt","run":"synthetic"}).to_string()),
        output: Some(
            json!({"receipt_task":2,"confirmation":{"confirmed":true,"run":"synthetic"}})
                .to_string(),
        ),
        orchestration_status: Status::Completed.into(),
        ..Default::default()
    };
    proof.check_completed(&state, "run-one")?;
    for change in [
        OrchestrationState {
            instance_id: "unrelated".into(),
            ..state.clone()
        },
        OrchestrationState {
            name: "different".into(),
            ..state.clone()
        },
        OrchestrationState {
            version: None,
            ..state.clone()
        },
        OrchestrationState {
            execution_id: Some("run-two".into()),
            ..state.clone()
        },
        OrchestrationState {
            execution_id: None,
            ..state.clone()
        },
        OrchestrationState {
            execution_id: Some(String::new()),
            ..state.clone()
        },
        OrchestrationState {
            orchestration_status: Status::Failed.into(),
            ..state.clone()
        },
        OrchestrationState {
            input: Some("{}".into()),
            ..state.clone()
        },
        OrchestrationState {
            output: Some("{".into()),
            ..state.clone()
        },
        OrchestrationState {
            output: Some(
                json!({"receipt_task":0,"confirmation":{"confirmed":true,"run":"synthetic"}})
                    .to_string(),
            ),
            ..state.clone()
        },
        OrchestrationState {
            output: Some(
                json!({"receipt_task":2,"confirmation":{"confirmed":true,"run":"another"}})
                    .to_string(),
            ),
            ..state.clone()
        },
        OrchestrationState {
            failure_details: Some(Default::default()),
            ..state.clone()
        },
    ] {
        assert!(proof.check_completed(&change, "run-one").is_err());
    }
    Ok(())
}

#[test]
fn single_id_purge_needs_an_absent_readback_even_with_a_completion_flag() -> Result<()> {
    for flag in [Some(true), None] {
        verify_purge(1, flag, true)?;
        assert!(verify_purge(1, flag, false).is_err());
        for count in [0, 2] {
            assert!(verify_purge(count, flag, true).is_err());
        }
    }
    assert!(verify_purge(1, Some(false), true).is_err());
    Ok(())
}
