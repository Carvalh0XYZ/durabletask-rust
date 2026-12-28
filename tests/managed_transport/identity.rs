//! Run offline constructors with synthetic settings in a clean child process.
//! No scenario signs in. A token request can reach only a server on loopback.
use durabletask::{
    connection_options::{ConnectionOptions, CredentialSpec, Identity},
    managed_options::RpcRole,
    managed_transport::{
        PreparedConnector,
        identity::{azure_credential, operator_factory},
    },
    resource_id::{AsyncCredential, Mode},
};
use std::{
    io::{Read as _, Write as _},
    net::TcpListener,
    process::Command,
    sync::mpsc::{Receiver, channel},
};

const CLIENT: &str = "00000000-0000-0000-0000-000000000001";
const TENANT: &str = "00000000-0000-0000-0000-000000000002";
const MISSING: &str = "/not-mounted/assertion";
const GOVERNMENT: &str = "https://login.microsoftonline.us/";

/// Run one scenario of `test` in a child process with only the given environment.
/// Returns false in the parent and true in the child, after `check` succeeds.
pub(super) fn in_child(
    test: &str,
    scenario: &str,
    environment: &[(&str, &str)],
    check: impl Fn(&str) -> anyhow::Result<()>,
) -> anyhow::Result<bool> {
    const MARK: &str = "DTS_CONSTRUCTOR_SCENARIO";
    const DONE: &str = "constructor scenario completed";
    if std::env::args().any(|arg| arg == "--show-output")
        && let Ok(scenario) = std::env::var(MARK)
    {
        check(&scenario)?;
        println!("{DONE}");
        return Ok(true);
    }
    let output = Command::new(std::env::current_exe()?)
        .env_clear()
        .env(MARK, scenario)
        .envs(environment.iter().copied())
        .args(["--exact", test, "--show-output", "--test-threads=1"])
        .output()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(DONE),
        "{scenario}: {stdout} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(false)
}

fn isolated(test: &str, check: impl Fn(&str) -> anyhow::Result<()>) -> anyhow::Result<()> {
    let configured = [
        ("AZURE_TENANT_ID", TENANT),
        ("AZURE_CLIENT_ID", CLIENT),
        ("AZURE_CLIENT_SECRET", "synthetic-client-secret"),
        ("AZURE_FEDERATED_TOKEN_FILE", MISSING),
        ("AZURE_AUTHORITY_HOST", ""),
    ];
    let mut invalid = configured;
    invalid[4].1 = "http://invalid.example";
    for (scenario, environment) in [
        ("empty", &[][..]),
        ("configured", &configured),
        ("invalid-authority", &invalid),
    ] {
        if in_child(test, scenario, environment, &check)? {
            break;
        }
    }
    Ok(())
}

/// Answer each request on a loopback port. The receiver gets the head of every
/// request before the client gets its answer.
fn serve(status: &'static str, body: &'static str) -> anyhow::Result<(String, Receiver<String>)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = format!("http://{}/identity", listener.local_addr()?);
    let (sender, requests) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream?;
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte)? == 1 {
                head.push(byte[0]);
            }
            let _ = sender.send(String::from_utf8_lossy(&head).into_owned());
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )?;
        }
        std::io::Result::Ok(())
    });
    Ok((address, requests))
}

fn trusted(mode: Mode, identity: Identity) -> anyhow::Result<AsyncCredential> {
    let spec = identity.for_mode(mode);
    operator_factory(spec.clone())(spec)
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

#[test]
fn managed_identity_asks_the_host_for_exactly_the_selected_identity() -> anyhow::Result<()> {
    const TEST: &str = "identity::managed_identity_asks_the_host_for_exactly_the_selected_identity";
    const TOKEN: &str = r#"{"access_token":"synthetic-token","expires_on":"4102444800","resource":"r","token_type":"Bearer"}"#;
    const REFUSED: &str = "synthetic-endpoint-answer";
    let check = |scenario: &str| {
        let identity = Identity {
            client_id: if scenario == "system" { "" } else { CLIENT }.into(),
            ..Default::default()
        };
        if scenario == "unsupported" {
            let error = trusted(Mode::ManagedIdentity, identity)
                .err()
                .expect("unsupported host");
            assert!(format!("{error:#}").contains("ManagedIdentityCredential"));
            return Ok(());
        }
        let credential = trusted(Mode::ManagedIdentity, identity)?;
        if scenario == "construct" {
            return Ok(());
        }
        let result = runtime()?.block_on(credential("https://durabletask.io/.default".into()));
        if scenario == "refused" {
            let error = format!("{:?}", result.err().expect("refused identity"));
            for private in [REFUSED, CLIENT, "127.0.0.1", "synthetic-header"] {
                assert!(!error.contains(private), "{error}");
            }
        } else {
            let token = result?;
            assert_eq!(token.value, "synthetic-token");
            assert_eq!(token.expires_on, 4_102_444_800);
        }
        Ok(())
    };
    for (scenario, status, body, count) in [
        ("construct", "200 OK", TOKEN, 0),
        ("system", "200 OK", TOKEN, 1),
        ("user", "200 OK", TOKEN, 1),
        ("refused", "400 Bad Request", REFUSED, 1),
        ("unsupported", "200 OK", TOKEN, 0),
    ] {
        let (endpoint, requests) = serve(status, body)?;
        let mut environment = vec![("IDENTITY_ENDPOINT", &*endpoint), ("NO_PROXY", "127.0.0.1")];
        environment.push(if scenario == "unsupported" {
            ("IMDS_ENDPOINT", &*endpoint)
        } else {
            ("IDENTITY_HEADER", "synthetic-header")
        });
        if in_child(TEST, scenario, &environment, check)? {
            break;
        }
        let requests: Vec<_> = requests.try_iter().collect();
        assert_eq!(requests.len(), count, "{scenario}: {requests:?}");
        for head in requests {
            let (line, headers) = head.split_once("\r\n").unwrap();
            assert!(
                line.contains("resource=https%3A%2F%2Fdurabletask.io&")
                    || line.contains("resource=https%3A%2F%2Fdurabletask.io "),
                "{line}"
            );
            assert_eq!(line.contains("client_id="), scenario != "system", "{line}");
            assert_eq!(line.contains(CLIENT), scenario != "system", "{line}");
            let headers = headers.to_ascii_lowercase();
            assert!(headers.contains("x-identity-header: synthetic-header"));
        }
    }
    Ok(())
}

#[test]
fn workload_identity_requires_configuration_and_accepts_webhook_settings() -> anyhow::Result<()> {
    isolated(
        "identity::workload_identity_requires_configuration_and_accepts_webhook_settings",
        |scenario| {
            let mut options = ConnectionOptions::new("scheduler.example.com", "hub", None);
            options.mode = Some(Mode::WorkloadIdentity);
            let result =
                PreparedConnector::prepare(&options, RpcRole::Worker, None, azure_credential);
            match scenario {
                "empty" => {
                    let error = result.err().expect("missing workload identity settings");
                    assert!(error.to_string().contains("WorkloadIdentityCredential"));
                    options.identity = Identity {
                        tenant_id: TENANT.into(),
                        client_id: CLIENT.into(),
                        token_file_path: MISSING.into(),
                        additional_tenants: vec!["*".into()],
                        ..Default::default()
                    };
                    let trusted = options.identity.for_mode(Mode::WorkloadIdentity);
                    PreparedConnector::prepare(
                        &options,
                        RpcRole::Worker,
                        None,
                        operator_factory(trusted),
                    )?;
                }
                "configured" => assert_eq!(result?.scope(), "https://durabletask.io/.default"),
                _ => assert!(format!("{:#}", result.err().unwrap()).contains("HTTPS")),
            }
            Ok(())
        },
    )
}

#[test]
fn environment_uses_only_process_identity_and_honors_authority_overrides() -> anyhow::Result<()> {
    isolated(
        "identity::environment_uses_only_process_identity_and_honors_authority_overrides",
        |scenario| {
            if scenario == "empty" {
                for identity in [
                    Identity::default(),
                    Identity {
                        tenant_id: TENANT.into(),
                        client_id: CLIENT.into(),
                        ..Default::default()
                    },
                ] {
                    let operator = Identity::default().for_mode(Mode::Environment);
                    let err = operator_factory(operator)(CredentialSpec {
                        mode: Mode::Environment,
                        identity,
                    })
                    .err()
                    .expect("missing environment");
                    assert!(err.to_string().contains("EnvironmentCredential"));
                }
                return Ok(());
            }
            for mode in [Mode::Environment, Mode::WorkloadIdentity] {
                let region = Some("usgovvirginia");
                let mut options =
                    ConnectionOptions::new("https://scheduler.example.com", "hub", region);
                options.mode = Some(mode);
                if scenario == "invalid-authority" {
                    let error = options
                        .prepare(region, operator_factory(options.identity.for_mode(mode)))
                        .err()
                        .expect("insecure authority");
                    let message = format!("{error:#}");
                    assert!(message.contains("HTTPS"));
                    assert!(!message.contains("synthetic-client-secret"));
                    options.identity.authority_host = GOVERNMENT.into();
                }
                let prepared =
                    options.prepare(region, operator_factory(options.identity.for_mode(mode)))?;
                assert!(prepared.scheduler.credential.is_some());
                assert_eq!(prepared.scheduler.endpoint, options.endpoint);
                assert_eq!(
                    prepared.scheduler.resource_id,
                    "https://durabletask.azure.us"
                );
                assert_eq!(
                    prepared.identity.authority_host,
                    options.identity.authority_host
                );
            }
            Ok(())
        },
    )
}

#[test]
fn cli_validates_the_selected_tenant_without_running_commands() -> anyhow::Result<()> {
    let mut spec = CredentialSpec {
        mode: Mode::AzureCLI,
        identity: Identity {
            tenant_id: TENANT.into(),
            additional_tenants: vec!["*".into()],
            ..Default::default()
        },
    };
    let _provider = operator_factory(spec.clone())(spec.clone())?;
    spec.identity.tenant_id = "invalid tenant".into();
    let error = operator_factory(spec.clone())(spec).err().unwrap();
    assert!(!format!("{error:?}").contains("invalid tenant"));
    Ok(())
}

#[test]
fn explicit_authority_cannot_silently_fall_back_to_the_webhook() {
    let mut requested = Identity::default().for_mode(Mode::WorkloadIdentity);
    requested.identity.authority_host = GOVERNMENT.into();
    let error = azure_credential(requested.clone())
        .err()
        .expect("explicit authority");
    assert!(error.to_string().contains("explicit"));
    let trusted = Identity::default().for_mode(Mode::WorkloadIdentity);
    for modified in [
        requested,
        Identity {
            token_file_path: MISSING.into(),
            ..Default::default()
        }
        .for_mode(Mode::WorkloadIdentity),
        Identity::default().for_mode(Mode::AzureCLI),
    ] {
        let error = operator_factory(trusted.clone())(modified)
            .err()
            .expect("operator mismatch");
        assert!(error.to_string().contains("operator"));
        assert!(!format!("{error:?}").contains(MISSING));
    }
}

#[test]
fn powershell_and_browser_construct_without_a_request() -> anyhow::Result<()> {
    const TEST: &str = "identity::powershell_and_browser_construct_without_a_request";
    in_child(TEST, "empty", &[], |_| {
        for mode in [Mode::AzurePowerShell, Mode::InteractiveBrowser] {
            let identity = Identity {
                client_id: CLIENT.into(),
                tenant_id: TENANT.into(),
                additional_tenants: vec!["*".into()],
                ..Default::default()
            };
            trusted(mode, identity.clone())?;
            trusted(mode, Identity::default())?;
            let invalid = Identity {
                tenant_id: "invalid'tenant".into(),
                ..identity
            };
            let error = format!("{:?}", trusted(mode, invalid).err().expect("tenant"));
            assert!(error.contains(&format!("{mode:?}Credential")), "{error}");
            assert!(!error.contains("invalid'tenant"), "{error}");
        }
        Ok(())
    })?;
    Ok(())
}

#[test]
fn browser_honors_the_authority_of_the_options_and_the_environment() -> anyhow::Result<()> {
    isolated(
        "identity::browser_honors_the_authority_of_the_options_and_the_environment",
        |scenario| {
            let result = trusted(Mode::InteractiveBrowser, Identity::default());
            if scenario == "invalid-authority" {
                let error = format!("{:#}", result.err().expect("insecure authority"));
                assert!(error.contains("HTTPS"), "{error}");
                let identity = Identity {
                    authority_host: GOVERNMENT.into(),
                    ..Default::default()
                };
                trusted(Mode::InteractiveBrowser, identity)?;
            } else {
                result?;
            }
            Ok(())
        },
    )
}

#[test]
fn default_azure_honors_the_authority_and_the_provider_selection() -> anyhow::Result<()> {
    const TEST: &str = "identity::default_azure_honors_the_authority_and_the_provider_selection";
    const SCOPE: &str = "https://durabletask.azure.us/.default";
    let check = |scenario: &str| {
        let mut identity = Identity {
            tenant_id: TENANT.into(),
            additional_tenants: vec!["*".into()],
            ..Default::default()
        };
        if scenario.starts_with("selection") {
            let error = trusted(Mode::DefaultAzure, identity)
                .err()
                .expect("selection");
            assert!(format!("{error:#}").contains("AZURE_TOKEN_CREDENTIALS"));
            return Ok(());
        }
        let runtime = runtime()?;
        let credential = trusted(Mode::DefaultAzure, identity.clone())?;
        if scenario == "defaults" {
            return Ok(());
        }
        // The constructor error of a provider appears only on a token request.
        let error = runtime
            .block_on(credential(SCOPE.into()))
            .err()
            .expect("no usable provider")
            .to_string();
        assert!(error.contains("EnvironmentCredential"), "{error}");
        assert!(
            !error.contains("synthetic") && !error.contains(TENANT),
            "{error}"
        );
        if scenario == "certificate" {
            // The chain stops and does not use another identity.
            assert!(error.contains("certificate"), "{error}");
            assert!(!error.contains("WorkloadIdentityCredential"), "{error}");
            return Ok(());
        }
        assert!(error.contains("HTTPS"), "{error}");
        // An explicit authority reaches the provider inside the chain.
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            identity.authority_host = format!("https://{}/", listener.local_addr()?);
            let credential = trusted(Mode::DefaultAzure, identity)?;
            tokio::select! {
                biased;
                connection = listener.accept() => connection.map(drop)?,
                _ = credential(SCOPE.into()) => panic!("no request to the explicit authority"),
            }
            anyhow::Ok(())
        })
    };
    let identity = [
        ("AZURE_TENANT_ID", TENANT),
        ("AZURE_CLIENT_ID", CLIENT),
        ("NO_PROXY", "127.0.0.1"),
    ];
    for (scenario, extra) in [
        ("defaults", &[("AZURE_AUTHORITY_HOST", "")][..]),
        (
            "authority",
            &[
                ("AZURE_CLIENT_SECRET", "synthetic-client-secret"),
                ("AZURE_TOKEN_CREDENTIALS", "EnvironmentCredential"),
                ("AZURE_AUTHORITY_HOST", "http://invalid.example"),
            ],
        ),
        (
            "certificate",
            &[("AZURE_CLIENT_CERTIFICATE_PATH", "/synthetic/certificate")],
        ),
        ("selection-empty", &[("AZURE_TOKEN_CREDENTIALS", "")]),
        ("selection-case", &[("AZURE_TOKEN_CREDENTIALS", "DEV")]),
        (
            "selection-unknown",
            &[("AZURE_TOKEN_CREDENTIALS", "Browser")],
        ),
    ] {
        let environment = [&identity[..], extra].concat();
        if in_child(TEST, scenario, &environment, check)? {
            break;
        }
    }
    Ok(())
}

/// Real child processes with synthetic tools on the search path.
#[cfg(unix)]
#[test]
fn developer_tools_run_in_order_and_the_chain_keeps_the_first_success() -> anyhow::Result<()> {
    use std::{fs, os::unix::fs::PermissionsExt as _};
    const TEST: &str =
        "identity::developer_tools_run_in_order_and_the_chain_keeps_the_first_success";
    const SCOPE: &str = "https://durabletask.io/.default";
    let check = |scenario: &str| {
        let identity = Identity {
            tenant_id: TENANT.into(),
            ..Default::default()
        };
        let mode = if scenario == "powershell" {
            Mode::AzurePowerShell
        } else {
            Mode::DefaultAzure
        };
        let credential = trusted(mode, identity)?;
        let expected = match scenario {
            "dev" => "synthetic-azd",
            "azureclicredential" => {
                let result = runtime()?.block_on(credential(SCOPE.into()));
                let error = format!("{:?}", result.err().expect("signed out"));
                assert!(error.contains("AzureCLICredential"), "{error}");
                assert!(!error.contains("synthetic-output"), "{error}");
                return Ok(());
            }
            _ => "synthetic-pwsh",
        };
        for _ in 0..2 {
            let token = runtime()?.block_on(credential(SCOPE.into()))?;
            assert_eq!(token.value, expected);
            assert_eq!(token.expires_on, 4_102_444_800);
        }
        Ok(())
    };
    for (scenario, expected) in [
        ("dev", &["az", "azd", "azd"][..]),
        ("azureclicredential", &["az"]),
        ("AzurePowerShellCredential", &["pwsh", "pwsh"]),
        ("powershell", &["pwsh", "pwsh"]),
    ] {
        let folder = std::env::temp_dir().join(format!("dt-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&folder)?;
        for (tool, action) in [
            ("az", "echo synthetic-output >&2; exit 1"),
            (
                "azd",
                // The background child keeps the output open after the tool ends.
                r#"tail -f /dev/null & echo $! >>"$TOOL_LOG.children"
echo '{"token":"synthetic-azd","expiresOn":"2100-01-01T00:00:00Z"}'"#,
            ),
            (
                "pwsh",
                r#"echo '{"Token":"synthetic-pwsh","ExpiresOn":4102444800}'"#,
            ),
        ] {
            let path = folder.join(tool);
            fs::write(
                &path,
                format!("#!/bin/sh\necho \"{tool} $*\" >>\"$TOOL_LOG\"\n{action}\n"),
            )?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        let log = folder.join("log");
        let path = format!("{}:/usr/bin:/bin", folder.display());
        let selection = if scenario == "powershell" {
            "az"
        } else {
            scenario
        };
        let environment = [
            ("PATH", &*path),
            ("TOOL_LOG", log.to_str().unwrap()),
            // PowerShell as the selected mode does not read this variable.
            ("AZURE_TOKEN_CREDENTIALS", selection),
        ];
        let child = in_child(TEST, scenario, &environment, check);
        let calls = fs::read_to_string(&log).unwrap_or_default();
        if !matches!(child, Ok(true))
            && let Ok(children) = fs::read_to_string(folder.join("log.children"))
        {
            Command::new("kill")
                .args(children.split_whitespace())
                .status()?;
        }
        fs::remove_dir_all(&folder)?;
        if child? {
            break;
        }
        let tools: Vec<_> = calls
            .lines()
            .filter_map(|line| line.split(' ').next())
            .collect();
        assert_eq!(tools, expected, "{scenario}");
        // The tenant of PowerShell is inside the encoded command.
        let named = calls.lines().filter(|line| line.contains(TENANT)).count();
        assert_eq!(named, tools.iter().filter(|tool| **tool != "pwsh").count());
    }
    Ok(())
}

#[path = "../../src/managed_transport/assertion.rs"]
mod assertion;

#[tokio::test]
async fn projected_assertion_refresh_reads_the_rotated_file() -> anyhow::Result<()> {
    use azure_identity::ClientAssertion;
    use std::fs;
    let path = std::env::temp_dir().join(format!("dt-{}", uuid::Uuid::new_v4()));
    let source = assertion::ProjectedAssertion(path.clone());
    assert!(!format!("{source:?}").contains(path.to_str().unwrap()));
    for value in ["initial", "rotated"] {
        fs::File::create_new(&path)?.write_all(value.as_bytes())?;
        let result = source.secret(None).await;
        fs::remove_file(&path)?;
        assert_eq!(result?, value);
    }
    let missing = source.secret(None).await.unwrap_err();
    assert!(!format!("{missing:?}").contains(path.to_str().unwrap()));
    Ok(())
}

// A pinned tenant must not use a different environment tenant or the host's
// identity. A configured but invalid secret provider must not fall through to
// the host. An absent provider must still allow the unscoped host to run.
#[test]
fn default_azure_respects_tenant_and_rejects_malformed_providers() -> anyhow::Result<()> {
    const TEST: &str = "identity::default_azure_respects_tenant_and_rejects_malformed_providers";
    const OTHER: &str = "00000000-0000-0000-0000-000000000003";
    const TOKEN: &str = r#"{"access_token":"synthetic-host","expires_on":"4102444800","resource":"r","token_type":"Bearer"}"#;
    for scenario in ["conflict", "managed", "malformed", "absent"] {
        let (endpoint, requests) = serve("200 OK", TOKEN)?;
        let mut environment = vec![
            ("IDENTITY_ENDPOINT", endpoint.as_str()),
            ("IDENTITY_HEADER", "synthetic-header"),
            ("NO_PROXY", "127.0.0.1"),
            ("AZURE_TOKEN_CREDENTIALS", "prod"),
        ];
        if matches!(scenario, "conflict" | "malformed") {
            environment.extend([
                ("AZURE_TENANT_ID", OTHER),
                ("AZURE_CLIENT_ID", CLIENT),
                ("AZURE_CLIENT_SECRET", "synthetic-secret"),
                ("AZURE_AUTHORITY_HOST", "http://invalid.example"),
            ]);
        }
        if in_child(TEST, scenario, &environment, |case| {
            let mut identity = Identity::default();
            if matches!(case, "conflict" | "managed") {
                identity.tenant_id = TENANT.into();
                identity.additional_tenants = vec!["*".into()];
            }
            let provider = trusted(Mode::DefaultAzure, identity)?;
            let result = runtime()?.block_on(provider("https://durabletask.io/.default".into()));
            if case == "absent" {
                assert_eq!(result?.value, "synthetic-host");
            } else {
                let error = result
                    .err()
                    .expect("unexpected credential fallback")
                    .to_string();
                let reason = match case {
                    "conflict" => "tenant conflict",
                    "managed" => "cannot select a tenant",
                    _ => "HTTPS",
                };
                assert!(error.contains(reason), "{case}: {error}");
                if case != "managed" {
                    assert!(!error.contains("WorkloadIdentityCredential"), "{error}");
                }
                for private in [TENANT, OTHER, "synthetic-secret"] {
                    assert!(!error.contains(private));
                }
            }
            Ok(())
        })? {
            break;
        }
        assert_eq!(
            requests.try_iter().count(),
            usize::from(scenario == "absent")
        );
    }
    Ok(())
}
