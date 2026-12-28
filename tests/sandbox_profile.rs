//! Offline managed sandbox profiles and activity routing.
use durabletask::{resource_id::Mode, sandbox_profile::*};
use prost::Message;
use std::collections::HashMap;

fn options(id: &str) -> ProfileOptions {
    let mut p = ProfileOptions::new(id);
    p.image.image_ref = "example.azurecr.io/python-worker:v1".into();
    p.image.managed_identity_client_id = "image-pull-client-id".into();
    p.scheduler_managed_identity_client_id = "scheduler-client-id".into();
    p
}
fn activity(name: &str, v: &str) -> Activity {
    Activity {
        name: name.into(),
        version: v.into(),
    }
}
fn configured(id: &str, name: &str, v: &str) -> ProfileOptions {
    let mut p = options(id);
    p.add_activity(activity(name, v)).unwrap();
    p
}
#[test]
fn normalization_retains_first_spelling_and_version_order() {
    assert_eq!(
        resolve_activities([activity("Straße", "v1"), activity("STRASSE", "v1")]),
        [activity("Straße", "v1")]
    );
    assert!(
        build_profiles([
            configured("left", "Straße", ""),
            configured("right", "STRASSE", "v1"),
        ])
        .is_err()
    );
    let mut p = options("range");
    p.add_activity("RemoteHello").unwrap();
    assert_eq!(p.activities, [activity("RemoteHello", "")]);
    p.add_activities([activity(" RangeA ", ""), activity("RangeB", " v1 ")])
        .unwrap();
    assert_eq!(
        resolve_activities(p.activities),
        [
            activity("RemoteHello", ""),
            activity("RangeA", ""),
            activity("RangeB", "v1")
        ]
    );
    assert_eq!(
        resolve_activities([
            activity(" RemoteHello ", ""),
            activity("", ""),
            activity("RemoteHello", ""),
            activity("remotehello", ""),
            activity("Other", "v1")
        ]),
        [activity("RemoteHello", ""), activity("Other", "v1")]
    );
}
#[test]
fn image_and_activity_options_survive_profile_encoding() {
    let mut p = options("preview");
    p.add_activity("RemoteHello").unwrap();
    p.image.image_ref = "example.azurecr.io/sandboxes-worker:v1".into();
    p.image.entrypoint.push("python".into());
    p.image.cmd.push("/app/remote_worker.py".into());
    p.cpu = "500m".into();
    p.memory = "1Gi".into();
    p.max_concurrent_activities = 3;
    p.environment_variables
        .insert("CUSTOM_ENV".into(), "custom-value".into());
    let bytes = p.build().unwrap().encode_to_vec();
    let profile = WorkerProfile::decode(bytes.as_slice()).unwrap();
    assert_eq!(profile.worker_profile_id, "preview");
    assert_eq!(profile.activities, [activity("RemoteHello", "")]);
    let image = profile.image.unwrap();
    assert_eq!(image.image_ref, "example.azurecr.io/sandboxes-worker:v1");
    assert_eq!(image.managed_identity_client_id, "image-pull-client-id");
    assert_eq!(image.entrypoint, ["python"]);
    assert_eq!(image.cmd, ["/app/remote_worker.py"]);
    assert_eq!(
        profile.scheduler_managed_identity_client_id,
        "scheduler-client-id"
    );
    let resources = profile.resources.unwrap();
    assert_eq!(resources.cpu, "500m");
    assert_eq!(resources.memory, "1Gi");
    assert_eq!(profile.environment_variables["CUSTOM_ENV"], "custom-value");
    assert_eq!(profile.max_concurrent_activities, 3);
    let mut p = configured("preview", "RemoteHello", "v1");
    p.image.entrypoint.push("python".into());
    p.image.cmd.push("/app/remote_worker.py".into());
    let profile = p.build().unwrap();
    assert_eq!(profile.activities, [activity("RemoteHello", "v1")]);
    let image = profile.image.unwrap();
    assert_eq!(image.image_ref, "example.azurecr.io/python-worker:v1");
    assert_eq!(image.managed_identity_client_id, "image-pull-client-id");
    assert_eq!(image.entrypoint, ["python"]);
    assert_eq!(image.cmd, ["/app/remote_worker.py"]);
}
#[test]
fn registry_projects_configured_profiles_and_function_names() {
    fn pytest_callable_remote_hello(_: (), value: i32) -> i32 {
        value
    }
    let mut p = configured("pytest-profile-a", "PytestRemoteHello", "v1");
    p.cpu = "500m".into();
    p.memory = "1Gi".into();
    p.max_concurrent_activities = 3;
    p.environment_variables
        .insert("SANDBOX_SAMPLE_MARKER".into(), "custom-value".into());
    let mut callable = options("pytest-callable-profile");
    callable
        .add_function(pytest_callable_remote_hello, None)
        .unwrap();
    let profiles = build_profiles([p, callable]).unwrap();
    let profile = &profiles[0];
    assert_eq!(profile.worker_profile_id, "pytest-profile-a");
    assert_eq!(profile.activities, [activity("PytestRemoteHello", "v1")]);
    let image = profile.image.as_ref().unwrap();
    assert_eq!(image.image_ref, "example.azurecr.io/python-worker:v1");
    assert_eq!(image.managed_identity_client_id, "image-pull-client-id");
    assert!(image.entrypoint.is_empty() && image.cmd.is_empty());
    assert_eq!(
        profile.scheduler_managed_identity_client_id,
        "scheduler-client-id"
    );
    let resources = profile.resources.as_ref().unwrap();
    assert_eq!(resources.cpu, "500m");
    assert_eq!(resources.memory, "1Gi");
    assert_eq!(profile.max_concurrent_activities, 3);
    assert_eq!(
        profile.environment_variables["SANDBOX_SAMPLE_MARKER"],
        "custom-value"
    );
    assert_eq!(profiles[1].worker_profile_id, "pytest-callable-profile");
    assert_eq!(
        profiles[1].activities,
        [activity("pytest_callable_remote_hello", "")]
    );
}
#[test]
fn required_profile_fields_identify_the_missing_role() {
    let error = build_profiles([options("pytest-empty-profile")])
        .unwrap_err()
        .to_string();
    assert!(error.contains("pytest-empty-profile") && error.contains("at least one activity"));
    let mut p = configured("preview", "RemoteHello", "");
    p.scheduler_managed_identity_client_id.clear();
    assert!(
        p.build()
            .unwrap_err()
            .to_string()
            .contains("managed identity client ID workers use")
    );
    let mut p = configured("preview", "RemoteHello", "");
    p.image.managed_identity_client_id.clear();
    assert!(
        p.build()
            .unwrap_err()
            .to_string()
            .contains("used to pull the worker image")
    );
}
#[test]
fn adc_tiers_preserve_valid_units_and_reject_fractional_or_excess_resources() {
    for (cpu, memory) in [
        ("250m", "512Mi"),
        ("500m", "1024Mi"),
        ("500M", "1024Mi"),
        ("0.5", "1Gi"),
        ("0.25", "512"),
        ("1", "1024mi"),
        ("2", "2048"),
        ("16", "32768Mi"),
    ] {
        let mut p = configured("preview", "RemoteHello", "");
        p.cpu = cpu.into();
        p.memory = memory.into();
        let resources = p.build().unwrap().resources.unwrap();
        assert_eq!(resources.cpu, cpu);
        assert_eq!(resources.memory, memory);
    }
    for cpu in [
        "0",
        "0m",
        "125m",
        "300m",
        "500.5m",
        "500Mi",
        "17",
        "999999999999999999999999999999",
    ] {
        let mut p = configured("preview", "RemoteHello", "");
        p.cpu = cpu.into();
        p.memory = "1024Mi".into();
        assert!(p.build().unwrap_err().to_string().contains("CPU"), "{cpu}");
    }
    for (cpu, memory) in [
        ("500m", "0"),
        ("500m", "0Mi"),
        ("500m", "0.1Gi"),
        ("500m", "512.5Mi"),
        ("500m", "1024.5"),
        ("250m", "513Mi"),
        ("500m", "2048Mi"),
        ("500m", "999999999999999999999999999999Gi"),
        ("500m", "500m"),
    ] {
        let mut p = configured("preview", "RemoteHello", "");
        p.cpu = cpu.into();
        p.memory = memory.into();
        assert!(
            p.build().unwrap_err().to_string().contains("memory"),
            "{memory}"
        );
    }
}
#[test]
fn routing_distinguishes_versions_and_reports_both_conflicting_profiles() {
    let profiles = build_profiles([
        configured("pytest-version-profile-a", "PytestVersionedActivity", "v1"),
        configured("pytest-version-profile-b", "PytestVersionedActivity", "v2"),
    ])
    .unwrap();
    assert_eq!(profiles.len(), 2);
    for (profile, id, v) in [
        (&profiles[0], "pytest-version-profile-a", "v1"),
        (&profiles[1], "pytest-version-profile-b", "v2"),
    ] {
        assert_eq!(profile.worker_profile_id, id);
        assert_eq!(profile.activities, [activity("PytestVersionedActivity", v)]);
    }
    for (prefix, name, left, right, expected) in [
        (
            "pytest-overlap-profile",
            "PytestOverlapRemoteHello",
            "",
            "",
            "pytestoverlapremotehello",
        ),
        (
            "pytest-unversioned-owner-profile",
            "PytestUnversionedOwner",
            "",
            "v9",
            "pytestunversionedowner@v9",
        ),
        (
            "pytest-versioned-owner-profile",
            "PytestVersionedOwner",
            "v9",
            "",
            "pytestversionedowner",
        ),
        (
            "pytest-same-version-profile",
            "PytestSameVersionActivity",
            "v3",
            "v3",
            "pytestsameversionactivity@v3",
        ),
    ] {
        let error = build_profiles([
            configured(&format!("{prefix}-a"), name, left),
            configured(&format!("{prefix}-b"), &name.to_lowercase(), right),
        ])
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "Sandbox activity '{expected}' is assigned to both worker profile '{prefix}-a' and '{prefix}-b'."
            )
        );
    }
}
#[test]
fn first_conflicting_owner_matches_registration_order() {
    let mut registrations = Vec::new();
    for name in ["Alpha", "alpha", "BETA", "Gamma"] {
        for version in ["", "v1", "v2", "V1"] {
            for id in ["profile-a", "profile-b", "profile-c"] {
                registrations.push((activity(name, version), id));
            }
        }
    }
    for seed in 0..25u32 {
        let mut order = registrations.clone();
        let mut state = seed;
        for i in (1..order.len()).rev() {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            order.swap(i, (state as usize) % (i + 1));
        }
        let mut index = OwnerIndex::default();
        for (i, (a, id)) in order.iter().enumerate() {
            let expected = order[..i]
                .iter()
                .find(|(other, owner)| {
                    owner != id
                        && a.name.eq_ignore_ascii_case(&other.name)
                        && (other.version.is_empty()
                            || a.version.is_empty()
                            || a.version == other.version)
                })
                .map(|(_, owner)| *owner);
            assert_eq!(
                index.conflict(a, id),
                expected,
                "seed {seed}, registration {i}"
            );
            index.add(a, id);
        }
    }
}
fn snapshot() -> HashMap<String, String> {
    [
        ("DTS_ENDPOINT", "https://example.scheduler"),
        ("DTS_TASK_HUB", "env-hub"),
        ("DTS_WORKER_PROFILE_ID", "env-profile"),
        ("DTS_SANDBOX_PROVIDER", "Sandbox"),
        ("DTS_SANDBOX_ID", "env-sandbox"),
        ("DTS_AUTHENTICATION", "ManagedIdentity"),
        ("DTS_UMI_CLIENT_ID", "worker-client-id"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect()
}
#[derive(Clone, Debug)]
struct Identity(String);
fn worker(
    env: &HashMap<String, String>,
    resource: Option<&str>,
) -> anyhow::Result<Routing<Identity>> {
    Routing::from_env(env, resource, |id| Ok(Identity(id.into())))
}
#[test]
fn start_and_heartbeat_encode_distinct_registration_messages() {
    let make = |id: Option<&str>| {
        WorkerMessage::start(
            "hub",
            "preview",
            2,
            [Activity::from("RemoteHello")],
            Some("Sandbox"),
            id,
        )
    };
    let wire = make(Some("sandbox-1")).unwrap().encode_to_vec();
    let Some(Payload::Start(s)) = WorkerMessage::decode(wire.as_slice()).unwrap().message else {
        panic!("expected start")
    };
    assert_eq!(s.task_hub, "hub");
    assert_eq!(s.worker_profile_id, "preview");
    assert_eq!(s.max_activities_count, 2);
    assert_eq!(s.sandbox_provider, 2);
    assert_eq!(s.dts_sandbox_identifier, "sandbox-1");
    assert_eq!(s.activities, [activity("RemoteHello", "")]);
    let wire = WorkerMessage::heartbeat(1).unwrap().encode_to_vec();
    assert_eq!(wire, [0x12, 2, 8, 1]);
    let Some(Payload::Heartbeat(h)) = WorkerMessage::decode(wire.as_slice()).unwrap().message
    else {
        panic!("expected heartbeat")
    };
    assert_eq!(h.active_activities_count, 1);
    for id in [None, Some(""), Some("   ")] {
        assert!(make(id).unwrap_err().to_string().contains("DTS sandbox ID"));
    }
}
#[test]
fn registration_and_filters_share_injected_settings() {
    let mut env = snapshot();
    let secure = worker(&env, None).unwrap();
    assert!(secure.secure_channel);
    assert_eq!(secure.credential.0, "worker-client-id");
    assert_eq!(secure.scheduler.mode(), Mode::ManagedIdentity);
    assert!(
        secure
            .register([])
            .unwrap_err()
            .to_string()
            .contains("registered activity")
    );
    env.insert("DTS_ENDPOINT".into(), "http://localhost:8080".into());
    env.insert("DTS_SANDBOX_PROVIDER".into(), "AcaSessionPool".into());
    env.insert("DTS_SANDBOX_MAX_ACTIVITIES".into(), "7".into());
    let w = worker(&env, None).unwrap();
    assert_eq!(w.endpoint, "http://localhost:8080");
    assert!(!w.secure_channel);
    assert_eq!(w.credential.0, "worker-client-id");
    assert_eq!(w.task_hub, "env-hub");
    assert_eq!(w.worker_profile_id, "env-profile");
    assert_eq!(w.max_activities, 7);
    let (filters, message) = w
        .register(["EnvActivity".into(), "OtherActivity".into()])
        .unwrap();
    assert_eq!(
        filters
            .activities
            .iter()
            .map(|a| a.name.as_str())
            .collect::<Vec<_>>(),
        ["EnvActivity", "OtherActivity"]
    );
    let Some(Payload::Start(s)) = message.message else {
        panic!("expected start")
    };
    assert_eq!(s.task_hub, "env-hub");
    assert_eq!(s.worker_profile_id, "env-profile");
    assert_eq!(s.max_activities_count, 7);
    assert_eq!(s.sandbox_provider, 1);
    assert_eq!(s.dts_sandbox_identifier, "env-sandbox");
    assert_eq!(
        s.activities,
        [activity("EnvActivity", ""), activity("OtherActivity", "")]
    );
}
#[test]
fn optional_provider_and_concurrency_use_sandbox_defaults() {
    for value in [None, Some(""), Some("ContainerApp")] {
        let mut env = snapshot();
        env.remove("DTS_SANDBOX_PROVIDER");
        if let Some(v) = value {
            env.insert("DTS_SANDBOX_PROVIDER".into(), v.into());
        }
        env.insert("DTS_SERVERLESS_MAX_ACTIVITIES".into(), "7".into());
        let w = worker(&env, None).unwrap();
        assert_eq!(w.max_activities, 100);
        let (_, message) = w.register(["RemoteHello".into()]).unwrap();
        let Some(Payload::Start(s)) = message.message else {
            panic!("expected start")
        };
        assert_eq!(s.sandbox_provider, 0);
    }
}
#[test]
fn invalid_injection_fails_before_registration() {
    for (key, values, reason) in [
        (
            "DTS_AUTHENTICATION",
            &[None, Some("DefaultAzureCredential")][..],
            "ManagedIdentity",
        ),
        ("DTS_UMI_CLIENT_ID", &[None][..], "DTS_UMI_CLIENT_ID"),
        (
            "DTS_SANDBOX_ID",
            &[None, Some(""), Some("   ")][..],
            "DTS_SANDBOX_ID",
        ),
        (
            "DTS_SANDBOX_MAX_ACTIVITIES",
            &[Some(""), Some("0"), Some("-1"), Some("many")][..],
            "positive integer",
        ),
    ] {
        for value in values {
            let mut env = snapshot();
            env.remove(key);
            if let Some(v) = value {
                env.insert(key.into(), (*v).into());
            } else if key == "DTS_AUTHENTICATION" {
                env.remove("DTS_UMI_CLIENT_ID");
            }
            let error = worker(&env, None).err().unwrap().to_string();
            assert!(error.contains(key) && error.contains(reason), "{error}");
        }
    }
    for resource in [" \t ", "///", "/.default", " /.DEFAULT/// "] {
        let error = worker(&snapshot(), Some(resource))
            .err()
            .unwrap()
            .to_string();
        assert!(
            error.contains("resource_id cannot be empty after normalization"),
            "{error}"
        );
    }
}
