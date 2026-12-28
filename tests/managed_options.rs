//! Offline scheduler options, request metadata and provider contention.
use anyhow::{Result, bail};
use durabletask::{
    connection_options::{ConnectionOptions, CredentialSpec, Identity},
    managed_options::*,
    resource_id::{AsyncCredential, Clock, Manager, Mode, Options, SyncCredential, Token},
    sandbox_profile::ProfileOptions,
};
use std::sync::{
    Arc, Barrier, Mutex,
    atomic::{AtomicU64, Ordering::SeqCst},
};
use tonic::{Request, service::Interceptor};

const HOST: &str = "scheduler.example.com";
fn clock(now: &Arc<AtomicU64>) -> Clock {
    let now = now.clone();
    Arc::new(move || now.load(SeqCst))
}
fn constant() -> Clock {
    Arc::new(|| 0)
}
fn reject<T>(result: Result<T>, expected: &str) {
    let error = result.err().expect("expected rejection");
    assert!(
        error.to_string().contains(expected),
        "{error} should contain {expected}"
    );
}
#[test]
fn authority_is_trimmed_for_the_provider_and_retained_in_the_snapshot() -> Result<()> {
    for mode in [
        Mode::DefaultAzure,
        Mode::Environment,
        Mode::InteractiveBrowser,
        Mode::WorkloadIdentity,
    ] {
        let mut options = ConnectionOptions::new("https://scheduler.example.com", "hub", None);
        options.mode = Some(mode);
        options.identity.authority_host = "  https://login.microsoftonline.us/  ".into();
        let expected = CredentialSpec {
            mode,
            identity: Identity {
                authority_host: "https://login.microsoftonline.us/".into(),
                ..Default::default()
            },
        };
        options.validate()?;
        assert_eq!(options.identity.for_mode(mode), expected);
        let prepared = options.prepare(None, |observed| {
            assert_eq!(observed, expected);
            Ok("offline")
        })?;
        assert_eq!(prepared.scheduler.credential, Some("offline"));
        assert_eq!(prepared.scheduler.endpoint, options.endpoint);
        assert_eq!(prepared.scheduler.resource_id, "https://durabletask.io");
        assert_eq!(
            prepared.identity.authority_host,
            "  https://login.microsoftonline.us/  "
        );
    }
    Ok(())
}
#[test]
fn programmatic_modes_are_case_sensitive_before_provider_selection() {
    for name in ["", "VisualStudio", "defaultazure", "Password"] {
        reject(
            credential_spec(name, &Identity::default()),
            &format!("unsupported DTS authentication type {name:?}"),
        );
    }
    let mut config = ConnectionOptions::<()>::new(HOST, "hub", None);
    reject(
        set_authentication(&mut config, "Password"),
        "unsupported DTS authentication type \"Password\"",
    );
    reject(
        resolve_provider("Password", &Identity::default(), |_| -> Result<()> {
            panic!("invalid provider")
        }),
        "unsupported DTS authentication type \"Password\"",
    );
    for mode in ["None", "TokenCredential", "Password"] {
        reject(
            resolve_provider(mode, &Identity::default(), |_| -> Result<()> {
                panic!("not an Azure Identity provider")
            }),
            "unsupported DTS authentication type",
        );
    }
}
#[test]
fn client_and_worker_reject_invalid_options_before_dialing() {
    reject(
        validate_options::<SyncCredential>(None),
        "options are required",
    );
    let mut o = ConnectionOptions::new("http://127.0.0.1:8080", "hub", None);
    o.mode = Some(Mode::None);
    for role in [RpcRole::Client, RpcRole::Worker] {
        let make = |config: Option<&ConnectionOptions<SyncCredential>>| {
            GoRpc::new(config, role, constant(), |_| {
                panic!("preflight must run first")
            })
        };
        reject(make(None), "options are required");
        o.hub.clear();
        reject(make(Some(&o)), "task hub name is required");
        o.hub = "hub".into();
        o.allow_insecure = false;
        reject(make(Some(&o)), "AllowInsecureConnection");
        o.allow_insecure = true;
        o.identity.tenant_id = "tenant".into();
        reject(make(Some(&o)), "Authentication None does not use TenantID");
        o.identity.tenant_id.clear();
        o.worker_id = "worker\r\nid".into();
        reject(make(Some(&o)), "worker ID");
        o.worker_id.clear();
    }
    o.mode = Some(Mode::TokenCredential);
    o.credential = Some(Arc::new(|_| panic!("no token on plaintext")));
    reject(
        GoRpc::new(Some(&o), RpcRole::Client, constant(), |_| unreachable!()),
        "plaintext",
    );
}
#[test]
fn negative_transport_values_cannot_wrap_into_unsigned_sdk_limits() {
    use SignedLimit::*;
    for (field, reason) in [
        (ReceiveBytes(-1), "maximum receive message size"),
        (SendBytes(-1), "maximum send message size"),
        (KeepaliveSeconds(-1), "keepalive time"),
        (KeepaliveTimeoutSeconds(-1), "keepalive timeout"),
        (MaximumTimerSeconds(-1), "maximum timer interval"),
        (RecreateSeconds(-1), "channel recreate minimum interval"),
    ] {
        let mut options = ConnectionOptions::<()>::new(HOST, "hub", None);
        let before = options.limits;
        reject(field.apply(&mut options), reason);
        assert_eq!(options.limits, before);
    }
}
#[test]
fn role_metadata_and_scope_follow_prepared_options() -> Result<()> {
    let client = "durabletask-go/dev (DurableTaskClient)";
    let worker = "durabletask-go/dev (DurableTaskWorker)";
    for (id, agent, expected, custom) in [
        ("", "", client, false),
        ("worker-1", "", worker, false),
        ("", "contoso-app/2.1", "contoso-app/2.1", false),
        ("worker-2", "contoso-app/2.1", "contoso-app/2.1", false),
        ("", "", client, true),
        ("", "agent", "agent", false),
        ("worker", "agent", "agent", false),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = calls.clone();
        let credential: SyncCredential = Arc::new(move |scope| {
            observed.lock().unwrap().push(scope.to_owned());
            Ok(Token {
                value: "token".into(),
                expires_on: 9999,
            })
        });
        let authenticated = custom || id == "worker";
        let mut options = ConnectionOptions::new(HOST, "hub", None);
        options.worker_id = id.into();
        options.user_agent = agent.into();
        if authenticated {
            options.mode = Some(Mode::TokenCredential);
            options.credential = Some(credential.clone());
        } else {
            options.mode = Some(Mode::None);
        }
        if custom {
            options.resource_id = "https://custom.example.com/".into();
        }
        let role = if id.is_empty() {
            RpcRole::Client
        } else {
            RpcRole::Worker
        };
        let mut rpc = GoRpc::new(Some(&options), role, constant(), |_| unreachable!())?;
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(rpc.requires_tls(), authenticated);
        if authenticated {
            assert!(Arc::ptr_eq(rpc.credential().unwrap(), &credential));
        } else {
            assert!(rpc.credential().is_none());
        }
        let scope = if custom {
            "https://custom.example.com/.default"
        } else {
            "https://durabletask.io/.default"
        };
        assert_eq!(rpc.scope(), scope);
        let first = rpc.call(Request::new(()))?;
        let md = first.metadata();
        assert_eq!(md.get("taskhub").unwrap(), "hub");
        assert_eq!(md.get("x-user-agent").unwrap(), expected);
        assert_eq!(
            md.get("workerid").map(|v| v.to_str().unwrap()),
            (!id.is_empty()).then_some(id)
        );
        if authenticated {
            assert_eq!(md.get("authorization").unwrap(), "Bearer token");
            let second = rpc.call(Request::new(()))?;
            assert_eq!(
                second.metadata().get("authorization"),
                md.get("authorization")
            );
            assert_eq!(*calls.lock().unwrap(), [scope]);
        } else {
            assert!(!md.contains_key("authorization"));
            assert_eq!(md.len(), 2 + usize::from(!id.is_empty()));
        }
    }
    Ok(())
}
#[test]
fn generated_worker_ids_are_unique_and_stable_per_worker() -> Result<()> {
    let first = default_worker_id();
    let second = default_worker_id();
    assert_ne!(first, second);
    let a: Vec<_> = first.split(',').collect();
    let b: Vec<_> = second.split(',').collect();
    assert_eq!(a.len(), 3);
    assert_eq!(b.len(), 3);
    assert_eq!(a[..2], b[..2]);
    assert_eq!(a[2].len(), 32);
    let mut o = ConnectionOptions::new(HOST, "test-taskhub", None);
    o.mode = Some(Mode::None);
    let mut worker = GoRpc::new(Some(&o), RpcRole::Worker, constant(), |_| unreachable!())?;
    let one = worker.call(Request::new(()))?;
    let two = worker.call(Request::new(()))?;
    let id = one.metadata().get("workerid").unwrap();
    assert!(!id.is_empty());
    assert_eq!(two.metadata().get("workerid"), Some(id));
    Ok(())
}
#[test]
fn token_scope_normalizes_whitespace_and_repeated_slashes() -> Result<()> {
    for (raw, scope) in [
        (
            "  https://durabletask.io  ",
            "https://durabletask.io/.default",
        ),
        (
            "https://durabletask.io///",
            "https://durabletask.io/.default",
        ),
        (
            "https://custom.example.com",
            "https://custom.example.com/.default",
        ),
    ] {
        let mut o = Options::<()>::new(HOST, "hub", None);
        o.resource_id = raw.into();
        o.mode = Mode::None;
        assert_eq!(o.prepare(None, |_| unreachable!())?.scope(), scope);
    }
    Ok(())
}
#[test]
fn sandbox_declaration_uses_the_pinned_resource_only_on_first_request() -> Result<()> {
    let mut p = ProfileOptions::new("profile");
    p.image.image_ref = "example.azurecr.io/app:v1".into();
    p.image.managed_identity_client_id = "image".into();
    p.scheduler_managed_identity_client_id = "worker".into();
    p.add_activity("remote")?;
    let profile = p.build()?;
    for (region, resource, expected) in [
        (None, None, "https://durabletask.io"),
        (Some("USDODEAST"), Some(""), "https://durabletask.azure.us"),
        (Some("UsGovVirginia"), None, "https://durabletask.azure.us"),
        (
            Some("usgovvirginia"),
            Some(" \thttps://durabletask.io/.DEFAULT/ \t"),
            "https://durabletask.io",
        ),
        (
            Some("usgovvirginia"),
            Some("api://custom/resource"),
            "api://custom/resource",
        ),
        (
            Some("westus2"),
            Some("api://custom/.default/.default"),
            "api://custom/.default",
        ),
        (
            Some("westus2"),
            Some("https://durabletask.azure.us"),
            "https://durabletask.azure.us",
        ),
    ] {
        let scopes = Arc::new(Mutex::new(Vec::new()));
        let observed = scopes.clone();
        let credential: SyncCredential = Arc::new(move |scope| {
            observed.lock().unwrap().push(scope.to_owned());
            Ok(Token {
                value: "configured-token".into(),
                expires_on: 9999999999,
            })
        });
        let client = SandboxActivitiesClient::new(
            "localhost:4001",
            "test-hub",
            region,
            resource,
            Some(credential),
            constant(),
        )?;
        assert!(scopes.lock().unwrap().is_empty());
        assert_eq!(client.host_address(), "localhost:4001");
        let request = client.declaration(profile.clone())?;
        assert_eq!(request.get_ref(), &profile);
        assert_eq!(request.metadata().get("taskhub").unwrap(), "test-hub");
        assert_eq!(
            request.metadata().get("authorization").unwrap(),
            "Bearer configured-token"
        );
        assert_eq!(*scopes.lock().unwrap(), [format!("{expected}/.default")]);
    }
    Ok(())
}
#[test]
fn anonymous_sandbox_still_validates_the_resource() {
    for resource in [" \t ", "///", "/.default", " /.DEFAULT/// "] {
        reject(
            SandboxActivitiesClient::new(
                "localhost:4001",
                "test-hub",
                None,
                Some(resource),
                None,
                constant(),
            ),
            "resource_id cannot be empty after normalization",
        );
    }
}
#[test]
fn synchronous_bursts_share_first_acquisition_and_refresh() -> Result<()> {
    let now = Arc::new(AtomicU64::new(0));
    let calls = Arc::new(AtomicU64::new(0));
    let observed = calls.clone();
    let provider: SyncCredential = Arc::new(move |_| {
        let n = observed.fetch_add(1, SeqCst) + 1;
        Ok(Token {
            value: format!("token-{n}"),
            expires_on: n * 3600,
        })
    });
    let manager = Manager::new(None, None, Some(provider), clock(&now))?;
    assert_eq!(calls.load(SeqCst), 0);
    for n in 1..=2 {
        let gate = Barrier::new(8);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    gate.wait();
                    assert_eq!(
                        manager.token_sync().unwrap().unwrap().value,
                        format!("token-{n}")
                    );
                });
            }
        });
        assert_eq!(calls.load(SeqCst), n);
        assert_eq!(manager.token_sync()?.unwrap().value, format!("token-{n}"));
        assert_eq!(calls.load(SeqCst), n);
        now.store(3601, SeqCst);
    }
    Ok(())
}
fn counted(now: &Arc<AtomicU64>, calls: &Arc<AtomicU64>) -> Result<Manager<AsyncCredential>> {
    let calls = calls.clone();
    let provider: AsyncCredential = Arc::new(move |_| {
        let n = calls.fetch_add(1, SeqCst) + 1;
        Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(Token {
                value: format!("token-{n}"),
                expires_on: n * 3600,
            })
        })
    });
    Manager::new(None, None, Some(provider), clock(now))
}
#[tokio::test]
async fn async_bursts_share_first_acquisition_and_refresh() -> Result<()> {
    let now = Arc::new(AtomicU64::new(0));
    let calls = Arc::new(AtomicU64::new(0));
    let manager = Arc::new(counted(&now, &calls)?);
    assert_eq!(calls.load(SeqCst), 0);
    for n in 1..=2 {
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let m = manager.clone();
            tasks.spawn(async move { m.token().await });
        }
        for _ in 0..16 {
            let token = tasks.join_next().await.unwrap()??.unwrap();
            assert_eq!(token.value, format!("token-{n}"));
        }
        assert_eq!(calls.load(SeqCst), n);
        now.store(3601, SeqCst);
    }
    Ok(())
}
#[derive(Debug)]
struct Unavailable;
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("credential unavailable")
    }
}
impl std::error::Error for Unavailable {}
#[tokio::test]
async fn failed_provider_releases_all_waiters_and_allows_recovery() -> Result<()> {
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let state = fail.clone();
    let provider: AsyncCredential = Arc::new(move |_| {
        let state = state.clone();
        Box::pin(async move {
            tokio::task::yield_now().await;
            if state.load(SeqCst) {
                bail!(Unavailable)
            }
            Ok(Token {
                value: "token-recovered".into(),
                expires_on: 3600,
            })
        })
    });
    let m = Manager::new(None, None, Some(provider), constant())?;
    let (a, b, c, d) = tokio::join!(m.token(), m.token(), m.token(), m.token());
    for outcome in [a, b, c, d] {
        assert!(outcome.err().unwrap().is::<Unavailable>());
    }
    fail.store(false, SeqCst);
    assert_eq!(m.token().await?.unwrap().value, "token-recovered");
    Ok(())
}
#[test]
fn async_guard_survives_runtime_replacement() -> Result<()> {
    let now = Arc::new(AtomicU64::new(0));
    let calls = Arc::new(AtomicU64::new(0));
    let m = counted(&now, &calls)?;
    for expected in ["token-1", "token-2"] {
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        assert_eq!(runtime.block_on(m.token())?.unwrap().value, expected);
        now.store(3601, SeqCst);
    }
    assert_eq!(calls.load(SeqCst), 2);
    Ok(())
}
#[tokio::test]
async fn python_interceptors_share_version_resolution_including_failures() -> Result<()> {
    for version in [Some("1.2.3"), None] {
        let lookups = AtomicU64::new(0);
        let package = PythonPackage::new(|name: &str| {
            assert_eq!(name, "durabletask-azuremanaged");
            lookups.fetch_add(1, SeqCst);
            version.map(str::to_owned)
        });
        let mut sync = ConnectionOptions::<SyncCredential>::new(HOST, "test-taskhub", None);
        sync.mode = Some(Mode::None);
        let mut asynchronous =
            ConnectionOptions::<AsyncCredential>::new(HOST, "test-taskhub", None);
        asynchronous.mode = Some(Mode::None);
        let mut client = package.interceptor(&sync, RpcRole::Client, constant())?;
        sync.worker_id = "test-worker-id".into();
        let mut worker = package.interceptor(&sync, RpcRole::Worker, constant())?;
        let async_client = package.interceptor(&asynchronous, RpcRole::Client, constant())?;
        let agent = if version.is_some() {
            "durabletask-python/1.2.3"
        } else {
            "durabletask-python/unknown"
        };
        let expected = [("taskhub", "test-taskhub"), ("x-user-agent", agent)];
        assert_eq!(client.headers().collect::<Vec<_>>(), expected);
        assert_eq!(async_client.headers().collect::<Vec<_>>(), expected);
        assert_eq!(
            worker.headers().collect::<Vec<_>>(),
            [expected[0], expected[1], ("workerid", "test-worker-id")]
        );
        assert_eq!(lookups.load(SeqCst), 1);
        let mut req = Request::new(());
        req.metadata_mut().insert("x-custom-header", "abc".parse()?);
        let request = client.call(req)?;
        assert_eq!(request.metadata().get("x-custom-header").unwrap(), "abc");
        assert_eq!(request.metadata().get("x-user-agent").unwrap(), agent);
        assert_eq!(
            worker
                .call(Request::new(()))?
                .metadata()
                .get("workerid")
                .unwrap(),
            "test-worker-id"
        );
        assert_eq!(
            async_client
                .intercept(Request::new(()))
                .await?
                .metadata()
                .get("x-user-agent")
                .unwrap(),
            agent
        );
    }
    Ok(())
}
#[test]
fn python_worker_defers_acquisition_and_generates_an_id() -> Result<()> {
    let calls = Arc::new(AtomicU64::new(0));
    let observed = calls.clone();
    let credential: SyncCredential = Arc::new(move |_| {
        observed.fetch_add(1, SeqCst);
        Ok(Token {
            value: "worker".into(),
            expires_on: 3600,
        })
    });
    let config = ConnectionOptions::with_credential(HOST, "test-taskhub", None, credential);
    let package = PythonPackage::new(|_: &str| None);
    let mut worker = package.interceptor(&config, RpcRole::Worker, constant())?;
    let (_, id) = worker
        .headers()
        .find(|(key, _)| *key == "workerid")
        .unwrap();
    assert!(!id.is_empty());
    assert_eq!(calls.load(SeqCst), 0);
    let request = worker.call(Request::new(()))?;
    assert_eq!(
        request.metadata().get("authorization").unwrap(),
        "Bearer worker"
    );
    assert_eq!(calls.load(SeqCst), 1);
    Ok(())
}
