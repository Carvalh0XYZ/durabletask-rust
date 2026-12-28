use std::time::Duration;

use anyhow::Result;
use durabletask::{
    connection_options::{ConnectionOptions, Identity, Limits},
    resource_id::Mode,
};

type Config = ConnectionOptions<&'static str>;
const HOST: &str = "scheduler.example.com";
const TLS: &str = "https://scheduler.example.com";
const HTTP: &str = "http://127.0.0.1:8080";
const PROVIDERS: [Mode; 7] = [
    Mode::DefaultAzure,
    Mode::ManagedIdentity,
    Mode::WorkloadIdentity,
    Mode::Environment,
    Mode::AzureCLI,
    Mode::AzurePowerShell,
    Mode::InteractiveBrowser,
];

fn config(mode: Option<Mode>) -> Config {
    let mut options = Config::new(HOST, "hub", None);
    options.mode = mode;
    options
}

fn rejects<T>(result: Result<T>, reason: &str) {
    let error = result.err().expect("invalid configuration accepted");
    assert!(
        error.to_string().contains(reason),
        "{error} (expected {reason})"
    );
}

#[test]
fn endpoint_authority_and_scheme() -> Result<()> {
    for (input, output) in [
        (HOST, TLS),
        (
            "https://scheduler.example.com:443",
            "https://scheduler.example.com:443",
        ),
        (
            "scheduler.example.com:443",
            "https://scheduler.example.com:443",
        ),
        ("  scheduler.example.com  ", TLS),
        ("https://scheduler.example.com/", TLS),
        ("[::1]:443", "https://[::1]:443"),
    ] {
        let options = Config::new(input, "hub", None);
        assert_eq!(options.validate()?, output);
    }
    for (input, reason) in [
        ("", "endpoint is required"),
        ("   ", "endpoint is required"),
        ("ftp://scheduler.example.com", "scheme"),
        ("grpc://scheduler.example.com", "scheme"),
        ("https://", "must include a host"),
        ("https://:443", "must include a host"),
        ("https://scheduler.example.com/path", "path"),
        ("https://user@scheduler.example.com", "user info"),
        ("https://user:pass@scheduler.example.com", "user info"),
        ("https://scheduler.example.com?a=b", "query parameters"),
        ("https://scheduler.example.com#frag", "fragment"),
        (
            "https://scheduler.example.com:notaport",
            "invalid DTS endpoint",
        ),
        (
            "https://scheduler.example.com:65536",
            "invalid DTS endpoint",
        ),
        ("https://scheduler.example.com:", "invalid DTS endpoint"),
        ("https://[invalid]", "invalid DTS endpoint"),
        ("https://scheduler.example.com//", "path"),
    ] {
        rejects(Config::new(input, "hub", None).validate(), reason);
    }
    Ok(())
}

#[test]
fn metadata_is_safe_before_preparation() -> Result<()> {
    for (worker, agent) in [("", ""), ("worker", "agent/1.0")] {
        let mut options = config(None);
        options.worker_id = worker.into();
        options.user_agent = agent.into();
        options.validate()?;
    }
    for (hub, worker, agent, reason) in [
        ("", "", "", "task hub name is required"),
        ("   ", "", "", "task hub name is required"),
        (" hub", "", "", "leading or trailing whitespace"),
        ("hub\nx", "", "", "cannot contain newlines"),
        ("hub\rx", "", "", "cannot contain newlines"),
        ("hub", "worker ", "", "worker ID"),
        ("hub", "worker\nid", "", "worker ID"),
        ("hub", "", " agent", "user agent"),
        ("hub", "", "agent\r\nx: y", "user agent"),
        ("hub", "", "agent\r\ninjected", "user agent"),
        ("hub", "worker\0id", "", "worker ID"),
    ] {
        let mut options = Config::new(HOST, hub, None);
        options.worker_id = worker.into();
        options.user_agent = agent.into();
        rejects(options.validate(), reason);
    }
    Ok(())
}

#[test]
fn plaintext_requires_opt_in_and_anonymous_mode() -> Result<()> {
    for (endpoint, mode, allow) in [
        (TLS, Mode::DefaultAzure, false),
        (HOST, Mode::DefaultAzure, false),
        (TLS, Mode::None, false),
        (TLS, Mode::DefaultAzure, true),
        (HTTP, Mode::None, true),
    ] {
        let mut options = Config::new(endpoint, "hub", None);
        options.mode = Some(mode);
        options.allow_insecure = allow;
        options.validate()?;
    }
    let mut options = Config::new(HTTP, "default", None);
    options.allow_insecure = true;
    for mode in [Some(Mode::DefaultAzure), Some(Mode::AzureCLI), None] {
        options.mode = mode;
        rejects(options.validate(), "cannot be used with credentials");
    }
    options.allow_insecure = false;
    for mode in [Mode::DefaultAzure, Mode::None] {
        options.mode = Some(mode);
        rejects(options.validate(), "requires AllowInsecureConnection");
    }
    options.allow_insecure = true;
    assert_eq!(options.validate()?, HTTP);
    let mut explicit = Config::with_credential(HTTP, "hub", None, "explicit");
    explicit.allow_insecure = true;
    rejects(explicit.validate(), "cannot be used with credentials");
    Ok(())
}

#[test]
fn credential_presence_is_mode_specific() -> Result<()> {
    for mode in [None, Some(Mode::DefaultAzure)] {
        let mut options = config(mode);
        options.validate()?;
        assert_eq!(
            options
                .prepare(None, |spec| {
                    assert_eq!(spec.mode, Mode::DefaultAzure);
                    Ok("default")
                })?
                .scheduler
                .credential,
            Some("default")
        );
        options.credential = Some("extra");
        rejects(options.validate(), "use Authentication TokenCredential");
    }
    for mode in PROVIDERS.into_iter().skip(1).chain([Mode::None]) {
        let mut options = config(Some(mode));
        options.validate()?;
        options.credential = Some("extra");
        rejects(
            options.validate(),
            &format!("credential is invalid for Authentication {mode:?}"),
        );
    }
    let mut options = Config::with_credential(HOST, "hub", None, "explicit");
    assert_eq!(options.mode, Some(Mode::TokenCredential));
    assert_eq!(options.credential, Some("explicit"));
    assert_eq!(options.resource_id, "https://durabletask.io");
    assert_eq!(options.limits.hello_timeout, Duration::from_secs(30));
    options.validate()?;
    options.credential = None;
    rejects(
        options.validate(),
        "TokenCredential authentication requires a credential",
    );
    Ok(())
}

fn identity() -> Identity {
    Identity {
        client_id: "  client  ".into(),
        tenant_id: "\ttenant\t".into(),
        token_file_path: " /token ".into(),
        additional_tenants: vec![" one ".into(), "".into(), "  ".into(), "two".into()],
        ..Identity::default()
    }
}

#[test]
fn identity_fields_are_checked_together() -> Result<()> {
    for mode in PROVIDERS {
        let mut options = config(Some(mode));
        options.identity = identity();
        options.validate()?;
    }
    let mut options = Config::new(HTTP, "default", None);
    options.mode = Some(Mode::None);
    options.allow_insecure = true;
    for (field, value) in [
        (
            "ClientID",
            Identity {
                client_id: "client".into(),
                ..Identity::default()
            },
        ),
        (
            "TenantID",
            Identity {
                tenant_id: "tenant".into(),
                ..Identity::default()
            },
        ),
        (
            "TokenFilePath",
            Identity {
                token_file_path: "/token".into(),
                ..Identity::default()
            },
        ),
        (
            "AdditionallyAllowedTenants",
            Identity {
                additional_tenants: vec!["one".into()],
                ..Identity::default()
            },
        ),
    ] {
        options.identity = value;
        rejects(
            options.validate(),
            &format!("Authentication None does not use {field}"),
        );
    }
    options.identity = identity();
    rejects(
        options.validate(),
        "ClientID, TenantID, TokenFilePath, AdditionallyAllowedTenants",
    );
    options.identity = Identity {
        client_id: "  ".into(),
        tenant_id: "\t".into(),
        additional_tenants: vec!["".into(), " ".into()],
        ..Identity::default()
    };
    options.validate()?;
    let mut explicit = Config::with_credential(HOST, "hub", None, "explicit");
    explicit.identity = identity();
    rejects(
        explicit.validate(),
        "Authentication TokenCredential does not use ClientID, TenantID",
    );
    explicit.identity = Identity {
        additional_tenants: vec!["".into()],
        ..Identity::default()
    };
    explicit.validate()?;
    Ok(())
}

fn assert_defaults(options: &Config) {
    assert_eq!(options.resource_id, "https://durabletask.io");
    assert_eq!(options.credential, None);
    assert!(options.worker_id.is_empty());
    assert!(options.user_agent.is_empty());
    let limits = &options.limits;
    assert_eq!(limits.hello_timeout, Duration::from_secs(30));
    assert_eq!(limits.max_receive_bytes, 67_108_864);
    assert_eq!(limits.max_send_bytes, 0);
    assert_eq!(limits.keepalive_interval, Duration::from_secs(120));
    assert_eq!(limits.keepalive_timeout, Duration::from_secs(20));
    assert_eq!(limits.max_timer_interval, Duration::from_secs(259_200));
    assert_eq!(limits.recovery.threshold(), 5);
    assert_eq!(
        limits.recovery.min_recreate_interval(),
        Duration::from_secs(30)
    );
}

#[test]
fn defaults_and_connection_string_modes() -> Result<()> {
    let options = Config::new(HOST, "hub", None);
    assert_eq!(options.endpoint, HOST);
    assert_eq!(options.hub, "hub");
    assert_eq!(options.mode, Some(Mode::DefaultAzure));
    assert!(!options.allow_insecure);
    assert_defaults(&options);
    options.validate()?;
    for (auth, mode, client, tenant, path, tenants) in [
        ("DefaultAzure", Mode::DefaultAzure, "", "", "", &[][..]),
        (
            "DefaultAzure;TenantID=tenant;AdditionallyAllowedTenants=*",
            Mode::DefaultAzure,
            "",
            "tenant",
            "",
            &["*"][..],
        ),
        (
            "ManagedIdentity;ClientID=client",
            Mode::ManagedIdentity,
            "client",
            "",
            "",
            &[][..],
        ),
        (
            "ManagedIdentity",
            Mode::ManagedIdentity,
            "",
            "",
            "",
            &[][..],
        ),
        (
            "WorkloadIdentity;ClientID=client;TenantID=tenant;TokenFilePath=/token;AdditionallyAllowedTenants=one, two",
            Mode::WorkloadIdentity,
            "client",
            "tenant",
            "/token",
            &["one", "two"][..],
        ),
        ("Environment", Mode::Environment, "", "", "", &[][..]),
        (
            "AzureCLI;TenantID=tenant",
            Mode::AzureCLI,
            "",
            "tenant",
            "",
            &[][..],
        ),
        (
            "AzurePowerShell;TenantID=tenant",
            Mode::AzurePowerShell,
            "",
            "tenant",
            "",
            &[][..],
        ),
        (
            "InteractiveBrowser;ClientID=client;TenantID=tenant",
            Mode::InteractiveBrowser,
            "client",
            "tenant",
            "",
            &[][..],
        ),
        (
            "AzureCLI;AdditionallyAllowedTenants=one,,  ,two,",
            Mode::AzureCLI,
            "",
            "",
            "",
            &["one", "two"][..],
        ),
        (
            "AzureCLI;AdditionallyAllowedTenants=",
            Mode::AzureCLI,
            "",
            "",
            "",
            &[][..],
        ),
        ("None", Mode::None, "", "", "", &[][..]),
        (" AzureCLI ;", Mode::AzureCLI, "", "", "", &[][..]),
    ] {
        let (endpoint, hub, input) = match auth {
            "None" => (
                HTTP,
                "default",
                format!("Endpoint={HTTP};TaskHub=default;Authentication=None"),
            ),
            " AzureCLI ;" => (
                HOST,
                "hub",
                format!("  Endpoint = {HOST} ;; TaskHub =\thub\t; Authentication ={auth}"),
            ),
            _ => (
                HOST,
                "hub",
                format!("Endpoint={HOST};TaskHub=hub;Authentication={auth}"),
            ),
        };
        let parsed = Config::parse(&input, None)?;
        assert_defaults(&parsed);
        assert_eq!(parsed.endpoint, endpoint);
        assert_eq!(parsed.hub, hub);
        assert_eq!(parsed.mode, Some(mode));
        assert_eq!(parsed.allow_insecure, mode == Mode::None);
        assert_eq!(parsed.identity.client_id, client);
        assert_eq!(parsed.identity.tenant_id, tenant);
        assert_eq!(parsed.identity.token_file_path, path);
        assert_eq!(parsed.identity.additional_tenants, tenants);
        parsed.validate()?;
    }
    let tls = Config::parse(
        &format!("Endpoint={TLS};TaskHub=hub;Authentication=DefaultAzure"),
        None,
    )?;
    assert!(!tls.allow_insecure);
    Ok(())
}

#[test]
fn invalid_strings_are_rejected_without_echoing_values() {
    for (input, reason) in [
        ("", "missing required Endpoint"),
        (
            "TaskHub=hub;Authentication=None",
            "missing required Endpoint",
        ),
        (
            "Endpoint= ;TaskHub=hub;Authentication=None",
            "missing required Endpoint",
        ),
        (
            "Endpoint=host;Authentication=None",
            "missing required TaskHub",
        ),
        (
            "Endpoint=host;TaskHub= ;Authentication=None",
            "missing required TaskHub",
        ),
        (
            "Endpoint=host;TaskHub=hub",
            "missing required Authentication",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=   ",
            "missing required Authentication",
        ),
        (
            "Endpoint=host;TaskHub;Authentication=None",
            "invalid connection string segment",
        ),
        (
            "Endpoint=host;=orphan;TaskHub=hub;Authentication=None",
            "unsupported connection string key",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=None;Typo=private",
            "unsupported connection string key",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=Password",
            "unsupported Authentication value",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=TokenCredential",
            "with_credential",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=VisualStudio",
            "explicit TokenCredential",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=VisualStudioCode",
            "explicit TokenCredential",
        ),
        (
            "Endpoint=https://host?tenant=a;TaskHub=hub;Authentication=None",
            "query parameters",
        ),
        (
            "Endpoint=https://host/hub;TaskHub=hub;Authentication=None",
            "cannot include a path",
        ),
        (
            "Endpoint=http://127.0.0.1:8080;TaskHub=default;Authentication=None;ClientID=client",
            "Authentication None does not use ClientID",
        ),
        (
            "Endpoint=host;TaskHub=hub;Authentication=DefaultAzure;ResourceId=  ",
            "empty after normalization",
        ),
        (
            "Endpoint=https://user:private@host;TaskHub=hub;Authentication=None",
            "user info",
        ),
    ] {
        let error = Config::parse(input, None)
            .err()
            .expect("accepted invalid input");
        assert!(
            error.to_string().contains(reason),
            "{error} (expected {reason})"
        );
        assert!(!format!("{error:#}").contains("private"));
    }
}

#[test]
fn keys_are_case_insensitive_and_last_value_wins() -> Result<()> {
    let canonical = "Endpoint=scheduler.example.com;TaskHub=hub;Authentication=WorkloadIdentity;ClientID=client;TenantID=tenant;TokenFilePath=/token;AdditionallyAllowedTenants=one";
    let lower = "endpoint=scheduler.example.com;taskhub=hub;authentication=WorkloadIdentity;clientid=client;tenantid=tenant;tokenfilepath=/token;additionallyallowedtenants=one";
    let upper = "ENDPOINT=scheduler.example.com;TASKHUB=hub;AUTHENTICATION=WorkloadIdentity;CLIENTID=client;TENANTID=tenant;TOKENFILEPATH=/token;ADDITIONALLYALLOWEDTENANTS=one";
    let mixed = "EnDpOiNt=scheduler.example.com;tAsKhUb=hub;AuThEnTiCaTiOn=WorkloadIdentity;cLiEnTiD=client;TeNaNtId=tenant;ToKeNfIlEpAtH=/token;AdDiTiOnAlLyAlLoWeDtEnAnTs=one";
    for input in [canonical, lower, upper, mixed] {
        let parsed = Config::parse(input, None)?;
        assert_eq!(parsed.endpoint, HOST);
        assert_eq!(parsed.hub, "hub");
        assert_eq!(parsed.mode, Some(Mode::WorkloadIdentity));
        assert_eq!(parsed.identity.client_id, "client");
        assert_eq!(parsed.identity.tenant_id, "tenant");
        assert_eq!(parsed.identity.token_file_path, "/token");
        assert_eq!(parsed.identity.additional_tenants, ["one"]);
    }
    let parsed = Config::parse(
        concat!(
            "Endpoint=first.example.com;TaskHub=first;Authentication=DefaultAzure;ClientID=first;",
            "TenantID=first;TokenFilePath=/first;AdditionallyAllowedTenants=first;",
            "endpoint=second.example.com;TASKHUB=second;authentication=WorkloadIdentity;",
            "clientid=second;TenantId=second;tokenfilepath=/second;AdditionallyAllowedTenants=second"
        ),
        None,
    )?;
    assert_eq!(parsed.endpoint, "second.example.com");
    assert_eq!(parsed.hub, "second");
    assert_eq!(parsed.mode, Some(Mode::WorkloadIdentity));
    assert_eq!(parsed.identity.client_id, "second");
    assert_eq!(parsed.identity.tenant_id, "second");
    assert_eq!(parsed.identity.token_file_path, "/second");
    assert_eq!(parsed.identity.additional_tenants, ["second"]);
    let cleared = Config::parse(
        "Endpoint=host;TaskHub=hub;Authentication=ManagedIdentity;ClientID=client;ClientID=",
        None,
    )?;
    assert!(cleared.identity.client_id.is_empty());
    rejects(
        Config::parse(
            "Endpoint=host;TaskHub=hub;Authentication=AzureCLI;Authentication=",
            None,
        ),
        "missing required Authentication",
    );
    let path = Config::parse(
        "Endpoint=host;TaskHub=hub;Authentication=WorkloadIdentity;TokenFilePath=/run/secrets/token=v2",
        None,
    )?;
    assert_eq!(path.identity.token_file_path, "/run/secrets/token=v2");
    Ok(())
}

#[test]
fn authentication_spelling_is_case_insensitive() -> Result<()> {
    for (mode, variants) in [
        (Mode::None, "None none NONE nOnE"),
        (
            Mode::DefaultAzure,
            "DefaultAzure defaultazure DEFAULTAZURE dEfAuLtAzUrE",
        ),
        (
            Mode::ManagedIdentity,
            "ManagedIdentity managedidentity MANAGEDIDENTITY",
        ),
        (
            Mode::WorkloadIdentity,
            "WorkloadIdentity workloadidentity WORKLOADIDENTITY",
        ),
        (Mode::Environment, "Environment environment ENVIRONMENT"),
        (Mode::AzureCLI, "AzureCLI azurecli AZURECLI AzureCli"),
        (
            Mode::AzurePowerShell,
            "AzurePowerShell azurepowershell AZUREPOWERSHELL",
        ),
        (
            Mode::InteractiveBrowser,
            "InteractiveBrowser interactivebrowser INTERACTIVEBROWSER",
        ),
    ] {
        let endpoint = if mode == Mode::None { HTTP } else { HOST };
        for value in variants.split_whitespace() {
            let parsed = Config::parse(
                &format!("Endpoint={endpoint};TaskHub=hub;Authentication={value}"),
                None,
            )?;
            assert_eq!(parsed.mode, Some(mode), "{value}");
        }
    }
    Ok(())
}

#[test]
fn authority_is_independent_of_endpoint_and_audience() -> Result<()> {
    const AUTHORITY: &str = "https://login.microsoftonline.us/";
    for key in [
        "AuthorityHost",
        "authorityhost",
        "AUTHORITYHOST",
        "AuThOrItYhOsT",
    ] {
        let input = format!(
            "Endpoint={HOST};TaskHub=hub;Authentication=DefaultAzure;ResourceId=api://Custom;AuthorityHost=https://previous.example;{key}= {AUTHORITY} "
        );
        let parsed = Config::parse(&input, None)?;
        assert_eq!(parsed.identity.authority_host, AUTHORITY);
        assert_eq!(parsed.resource_id, "api://Custom");
        assert_eq!(parsed.endpoint, HOST);
    }
    for authority in [
        " ",
        "http://login.example",
        "login.example",
        "https://",
        "https://user@login.example",
        "https://login.example/tenant",
        "https://login.example?query=1",
        "https://login.example#fragment",
    ] {
        let mut options = config(None);
        options.identity.authority_host = authority.into();
        rejects(
            options.validate(),
            "AuthorityHost must be an HTTPS authority URL",
        );
    }
    for mode in [
        Mode::None,
        Mode::TokenCredential,
        Mode::ManagedIdentity,
        Mode::AzureCLI,
        Mode::AzurePowerShell,
    ] {
        let mut options = config(Some(mode));
        if mode == Mode::TokenCredential {
            options.credential = Some("explicit");
        }
        options.identity.authority_host = format!("  {AUTHORITY}  ");
        rejects(options.validate(), "does not use AuthorityHost");
    }
    for mode in [
        Mode::DefaultAzure,
        Mode::WorkloadIdentity,
        Mode::Environment,
        Mode::InteractiveBrowser,
    ] {
        let mut options = config(Some(mode));
        options.identity.authority_host = format!("  {AUTHORITY}  ");
        options.validate()?;
        let expected = options.identity.for_mode(mode);
        assert_eq!(expected.identity.authority_host, AUTHORITY);
        let prepared = options.prepare(None, |spec| {
            assert_eq!(spec, expected);
            Ok("built")
        })?;
        assert_eq!(prepared.scheduler.endpoint, TLS);
        assert_eq!(prepared.scheduler.resource_id, options.resource_id);
        assert_eq!(
            prepared.identity.authority_host,
            options.identity.authority_host
        );
    }
    Ok(())
}

#[test]
fn only_applicable_fields_reach_each_provider() {
    for (mode, client, tenant, file, tenants) in [
        (Mode::None, "", "", "", &[][..]),
        (Mode::DefaultAzure, "", "tenant", "", &["one", "two"][..]),
        (Mode::ManagedIdentity, "client", "", "", &[][..]),
        (
            Mode::WorkloadIdentity,
            "client",
            "tenant",
            "/token",
            &["one", "two"][..],
        ),
        (Mode::Environment, "", "", "", &[][..]),
        (Mode::AzureCLI, "", "tenant", "", &["one", "two"][..]),
        (Mode::AzurePowerShell, "", "tenant", "", &["one", "two"][..]),
        (
            Mode::InteractiveBrowser,
            "client",
            "tenant",
            "",
            &["one", "two"][..],
        ),
        (Mode::TokenCredential, "", "", "", &[][..]),
    ] {
        let spec = identity().for_mode(mode);
        assert_eq!(spec.mode, mode);
        assert_eq!(spec.identity.client_id, client);
        assert_eq!(spec.identity.tenant_id, tenant);
        assert_eq!(spec.identity.token_file_path, file);
        assert_eq!(spec.identity.additional_tenants, tenants);
        assert!(spec.identity.authority_host.is_empty());
        let empty = Identity::default().for_mode(mode);
        assert_eq!(empty.mode, mode);
        assert_eq!(empty.identity, Identity::default());
    }
    for (raw, expected) in [
        (vec![], vec![]),
        (vec!["", "   ", "\t"], vec![]),
        (vec![" one ", "", "two", " * "], vec!["one", "two", "*"]),
        (vec!["one", "one"], vec!["one", "one"]),
    ] {
        let fields = Identity {
            additional_tenants: raw.into_iter().map(String::from).collect(),
            ..Identity::default()
        };
        assert_eq!(
            fields.for_mode(Mode::AzureCLI).identity.additional_tenants,
            expected
        );
    }
}

#[test]
fn preparation_validates_first_and_preserves_provider_errors() {
    let mut options = config(Some(Mode::AzureCLI));
    options.hub.clear();
    rejects(
        options.prepare(None, |_| panic!("constructed before validation")),
        "task hub name is required",
    );
    for mode in [Mode::AzureCLI, Mode::ManagedIdentity] {
        let options = config(Some(mode));
        let failure = options
            .prepare(None, |_| {
                Err(std::io::Error::other("construction failed").into())
            })
            .err()
            .expect("provider failure was lost");
        assert_eq!(
            failure
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .to_string(),
            "construction failed"
        );
    }
}

#[test]
fn preparation_selects_one_credential_source() -> Result<()> {
    for mode in PROVIDERS {
        let mut options = config(Some(mode));
        options.identity = identity();
        let mut observed = Vec::new();
        let prepared = options.prepare(None, |spec| {
            observed.push(spec);
            Ok("built")
        })?;
        assert_eq!(observed, [options.identity.for_mode(mode)]);
        assert_eq!(prepared.scheduler.mode, Mode::TokenCredential);
        assert_eq!(prepared.scheduler.credential, Some("built"));
        assert_eq!(options.credential, None);
        let empty = config(Some(mode)).prepare(None, |_| Ok("built"))?;
        assert_eq!(empty.scheduler.mode, Mode::TokenCredential);
        assert_eq!(empty.scheduler.credential, Some("built"));
    }
    let explicit = Config::with_credential(HOST, "hub", None, "explicit");
    let prepared = explicit.prepare(None, |_| panic!("replaced explicit credential"))?;
    assert_eq!(prepared.scheduler.mode, Mode::TokenCredential);
    assert_eq!(prepared.scheduler.credential, Some("explicit"));
    let mut anonymous = Config::new(HTTP, "hub", None);
    anonymous.mode = Some(Mode::None);
    anonymous.allow_insecure = true;
    let prepared = anonymous.prepare(None, |_| panic!("anonymous provider"))?;
    assert_eq!(prepared.scheduler.mode, Mode::None);
    assert_eq!(prepared.scheduler.credential, None);
    Ok(())
}

#[test]
fn limits_and_tenants_are_snapshotted_before_use() -> Result<()> {
    let mut options = config(Some(Mode::DefaultAzure));
    options.identity.additional_tenants.push("tenant".into());
    options.resource_id.clear();
    options.limits = Limits {
        hello_timeout: Duration::ZERO,
        max_receive_bytes: 0,
        max_timer_interval: Duration::ZERO,
        keepalive_timeout: Duration::ZERO,
        ..Limits::default()
    };
    let prepared = options.prepare(None, |_| Ok("built"))?;
    options.identity.additional_tenants[0] = "changed".into();
    assert_eq!(prepared.identity.additional_tenants, ["tenant"]);
    assert_eq!(prepared.scheduler.resource_id, "https://durabletask.io");
    assert_eq!(prepared.limits.hello_timeout, Duration::from_secs(30));
    assert_eq!(prepared.limits.max_receive_bytes, 67_108_864);
    assert_eq!(prepared.limits.max_send_bytes, 0);
    assert_eq!(
        prepared.limits.max_timer_interval,
        Duration::from_secs(259_200)
    );
    assert_eq!(prepared.limits.keepalive_timeout, Duration::from_secs(20));
    assert_eq!(options.limits.hello_timeout, Duration::ZERO);
    let gov = Config::parse(
        "Endpoint=host;TaskHub=hub;Authentication=DefaultAzure;ResourceId=",
        Some("USGovWest"),
    )?;
    assert_eq!(gov.resource_id, "https://durabletask.azure.us");
    Ok(())
}

#[test]
fn message_and_keepalive_boundaries() -> Result<()> {
    let mut options = config(None);
    options.limits.max_receive_bytes = 65_535;
    rejects(options.validate(), "maximum receive message size");
    options.limits.max_receive_bytes = 65_536;
    options.limits.max_send_bytes = 65_535;
    rejects(options.validate(), "maximum send message size");
    options.limits.max_send_bytes = 65_536;
    options.limits.keepalive_interval = Duration::from_secs(29);
    rejects(options.validate(), "keepalive time");
    options.limits.keepalive_interval = Duration::from_secs(30);
    options.validate()?;
    options.limits.keepalive_timeout = Duration::from_secs(30);
    rejects(options.validate(), "must be less than keepalive time");
    options.limits.keepalive_timeout = Duration::from_secs(31);
    rejects(options.validate(), "must be less than keepalive time");
    options.limits.keepalive_interval = Duration::ZERO;
    options.validate()?;
    Ok(())
}

#[test]
fn validated_options_feed_existing_scope_and_rpc_builder() -> Result<()> {
    let options = Config::parse(
        "Endpoint=scheduler.example.com;TaskHub=hub;Authentication=Environment;ResourceId=  api://custom/.default/.default  ;AuthorityHost=https://login.example/",
        None,
    )?;
    let prepared = options.prepare(None, |spec| {
        assert_eq!(spec.identity.authority_host, "https://login.example/");
        Ok("built")
    })?;
    let scheduler = prepared
        .scheduler
        .prepare(None, |_| panic!("duplicate construction"))?;
    assert_eq!(scheduler.scope(), "api://custom/.default/.default");
    let rpc = scheduler.rpc(
        durabletask::resource_id::Role::Client,
        std::sync::Arc::new(|| 0),
    )?;
    assert_eq!(rpc.endpoint(), TLS);
    Ok(())
}

mod transport {
    use super::*;
    use durabletask::{
        HistoryQuery, resilience::ClientPolicy, resource_id::AsyncCredential, wire::*,
    };
    use prost::Message;
    use std::{
        convert::Infallible,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll},
    };
    use tokio::task::JoinSet;
    use tonic::{
        Request, Response, Status,
        body::Body,
        codegen::{BoxFuture, BoxStream, Service, http, tokio_stream},
        server::{Grpc, NamedService, ServerStreamingService, UnaryService},
        transport::{Server, server::TcpIncoming},
    };
    use tonic_prost::ProstCodec;

    #[derive(Clone, Default)]
    struct Hub(Arc<AtomicUsize>);

    impl NamedService for Hub {
        const NAME: &'static str = "TaskHubSidecarService";
    }

    impl Service<http::Request<Body>> for Hub {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let service = self.clone();
            Box::pin(async move {
                Ok(match request.uri().path() {
                    "/TaskHubSidecarService/WaitForInstanceStart" => {
                        Status::unavailable("scheduler restarting").into_http()
                    }
                    "/TaskHubSidecarService/WaitForInstanceCompletion" => {
                        // Keep the RPC open until the local gRPC deadline expires.
                        std::future::pending().await
                    }
                    "/TaskHubSidecarService/GetInstance" => {
                        Grpc::new(ProstCodec::<GetInstanceResponse, GetInstanceRequest>::new())
                            .unary(service, request)
                            .await
                    }
                    "/TaskHubSidecarService/StreamInstanceHistory" => {
                        Grpc::new(ProstCodec::<HistoryChunk, StreamInstanceHistoryRequest>::new())
                            .server_streaming(service, request)
                            .await
                    }
                    _ => Status::unimplemented("unrecognized method").into_http(),
                })
            })
        }
    }

    impl UnaryService<GetInstanceRequest> for Hub {
        type Response = GetInstanceResponse;
        type Future = BoxFuture<Response<Self::Response>, Status>;

        fn call(&mut self, request: Request<GetInstanceRequest>) -> Self::Future {
            let index = self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                let headers = request.metadata();
                assert_eq!(headers.get("taskhub").unwrap(), "example");
                assert!(headers.get("authorization").is_none());
                let worker = headers
                    .get("workerid")
                    .map(|v| v.to_str().unwrap())
                    .unwrap_or_default();
                let agent = headers.get("x-user-agent").unwrap().to_str().unwrap();
                if index == 0 {
                    return Err(Status::unavailable("replace channel"));
                }
                Ok(Response::new(GetInstanceResponse {
                    exists: true,
                    orchestration_state: Some(OrchestrationState {
                        name: format!("{worker}/{agent}"),
                        instance_id: request.get_ref().encoded_len().to_string(),
                        ..Default::default()
                    }),
                }))
            })
        }
    }

    impl ServerStreamingService<StreamInstanceHistoryRequest> for Hub {
        type Response = HistoryChunk;
        type ResponseStream = BoxStream<HistoryChunk>;
        type Future = BoxFuture<Response<Self::ResponseStream>, Status>;
        fn call(&mut self, request: Request<StreamInstanceHistoryRequest>) -> Self::Future {
            let large = request.get_ref().instance_id == "large";
            Box::pin(async move {
                let sizes = [32768, 32768, 32768, if large { 65536 } else { 1 }];
                let stream: Self::ResponseStream =
                    Box::pin(tokio_stream::iter(sizes.into_iter().map(|size| {
                        Ok(HistoryChunk {
                            events: vec![HistoryEvent {
                                event_type: Some(history_event::EventType::GenericEvent(
                                    GenericEvent {
                                        data: Some("x".repeat(size)),
                                    },
                                )),
                                ..Default::default()
                            }],
                        })
                    })));
                Ok(Response::new(stream))
            })
        }
    }

    #[tokio::test]
    async fn rpc_limits_and_role_metadata_survive_reconnection() -> Result<()> {
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into())?;
        let url = format!("http://{}", incoming.local_addr()?);
        let hub = Hub::default();
        let mut server = JoinSet::new();
        server.spawn(
            Server::builder()
                .add_service(hub.clone())
                .serve_with_incoming(incoming),
        );
        let mut options = ConnectionOptions::<AsyncCredential>::new(&url, "example", None);
        options.allow_insecure = true;
        assert!(
            options
                .connect(
                    None,
                    |_| panic!("must validate before resolving"),
                    Arc::new(|| 0)
                )
                .await
                .is_err()
        );
        options.mode = Some(Mode::None);
        options.limits.recovery = ClientPolicy::new(1, 0.0)?;
        options.limits.max_send_bytes = 65536;
        options.limits.max_receive_bytes = 65536;
        options.user_agent = "sample-agent/1".into();
        let mut client = options.connect(None, |_| panic!(), Arc::new(|| 0)).await?;
        let failure = client.get("retry", false).await.unwrap_err();
        assert_eq!(
            failure.downcast_ref::<Status>().unwrap().code(),
            tonic::Code::Unavailable
        );
        let exact = "a".repeat(65536 - 4);
        let reply = client.get(&exact, false).await?.unwrap();
        assert_eq!(reply.instance_id, "65536");
        assert_eq!(reply.name, "/sample-agent/1");
        let over = exact + "b";
        assert!(client.get(&over, false).await.is_err());
        assert_eq!(hub.0.load(Ordering::Relaxed), 2);
        let query = HistoryQuery::new("", 0, 0)?;
        assert_eq!(client.history("normal", &query).await?.events.len(), 4);
        let err = client.history("large", &query).await.unwrap_err();
        assert_eq!(
            err.downcast_ref::<Status>().unwrap().code(),
            tonic::Code::OutOfRange
        );
        options.worker_id = "worker-2".into();
        options.limits.max_send_bytes = 0;
        options.limits.max_receive_bytes = 0;
        let mut worker = options.connect(None, |_| panic!(), Arc::new(|| 0)).await?;
        let reply = worker.get(&over, false).await?.unwrap();
        assert_eq!(reply.name, "worker-2/sample-agent/1");
        assert_eq!(reply.instance_id, "65537");
        assert_eq!(worker.history("large", &query).await?.events.len(), 4);
        Ok(())
    }
}
