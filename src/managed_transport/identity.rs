//! Optional Azure Identity factory for explicitly selected scheduler providers.
use crate::{
    connection_options::{CredentialSpec, Identity},
    resource_id::{AsyncCredential, Mode, Token},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use azure_core::{
    cloud::{CloudConfiguration, CustomConfiguration},
    credentials::TokenCredential,
    http::{ClientOptions, new_http_client},
};
use azure_identity::{
    AzureCliCredential, AzureCliCredentialOptions, AzureDeveloperCliCredential,
    AzureDeveloperCliCredentialOptions, ClientAssertionCredential,
    ClientAssertionCredentialOptions, ClientSecretCredential, ClientSecretCredentialOptions,
    Executor,
};
use std::{env, sync::Arc};
#[path = "assertion.rs"]
mod assertion;
mod browser;
mod chain;
mod managed;
mod powershell;
mod process;
mod provider;
use assertion::ProjectedAssertion;
use chain::{Chain, Kind, Unusable};
use provider::{Failure, Library, Provider};

fn configured(value: String, key: &str) -> Result<String> {
    if !value.is_empty() {
        return Ok(value);
    }
    env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .with_context(|| format!("missing {key}"))
}

/// The explicit HTTPS origin, or the one of the environment. Returns nothing for
/// the public cloud.
fn authority_origin(authority: String) -> Result<Option<String>> {
    let host = if authority.is_empty() {
        match env::var("AZURE_AUTHORITY_HOST") {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => String::new(),
            Err(_) => bail!("invalid AZURE_AUTHORITY_HOST"),
        }
    } else {
        authority
    };
    if host.is_empty() {
        return Ok(None);
    }
    let uri: tonic::codegen::http::Uri = host.parse().ok().context("invalid authority host")?;
    ensure!(
        uri.scheme_str() == Some("https")
            && uri.host().is_some()
            && uri.path() == "/"
            && uri.query().is_none()
            && !host.contains(['@', '#']),
        "authority host must be an HTTPS origin"
    );
    Ok(Some(host))
}

fn client_options(authority: String) -> Result<ClientOptions> {
    let cloud = match authority_origin(authority)? {
        None => CloudConfiguration::AzurePublic,
        Some(host) => {
            let mut config = CustomConfiguration::default();
            config.authority_host = host;
            CloudConfiguration::Custom(config)
        }
    };
    Ok(ClientOptions {
        cloud: Some(Arc::new(cloud)),
        ..Default::default()
    })
}

fn workload(identity: Identity) -> Result<Arc<dyn TokenCredential>> {
    let tenant = configured(identity.tenant_id, "AZURE_TENANT_ID")?;
    let client = configured(identity.client_id, "AZURE_CLIENT_ID")?;
    let path = configured(identity.token_file_path, "AZURE_FEDERATED_TOKEN_FILE")?;
    let options = ClientAssertionCredentialOptions {
        client_options: client_options(identity.authority_host)?,
    };
    Ok(ClientAssertionCredential::new(
        tenant,
        client,
        ProjectedAssertion(path.into()),
        Some(options),
    )
    .ok()
    .context("invalid Azure credential configuration")?)
}

fn environment(authority: String, pinned: &str) -> Result<Arc<dyn TokenCredential>> {
    let tenant = configured(String::new(), "AZURE_TENANT_ID")?;
    ensure!(
        pinned.is_empty() || pinned.eq_ignore_ascii_case(&tenant),
        "tenant conflict with environment credential"
    );
    let client = configured(String::new(), "AZURE_CLIENT_ID")?;
    let secret = configured(String::new(), "AZURE_CLIENT_SECRET")?;
    let options = ClientSecretCredentialOptions {
        client_options: client_options(authority)?,
    };
    Ok(
        ClientSecretCredential::new(&tenant, client, secret.into(), Some(options))
            .ok()
            .context("invalid Azure credential configuration")?,
    )
}

fn cli(tenant: String, executor: Option<Arc<dyn Executor>>) -> Result<Arc<dyn TokenCredential>> {
    Ok(AzureCliCredential::new(Some(AzureCliCredentialOptions {
        tenant_id: (!tenant.is_empty()).then_some(tenant),
        executor,
        ..Default::default()
    }))
    .ok()
    .context("invalid Azure CLI configuration")?)
}

fn developer_cli(tenant: String, executor: Arc<dyn Executor>) -> Result<Arc<dyn TokenCredential>> {
    Ok(
        AzureDeveloperCliCredential::new(Some(AzureDeveloperCliCredentialOptions {
            tenant_id: (!tenant.is_empty()).then_some(tenant),
            executor: Some(executor),
        }))
        .ok()
        .context("invalid Azure Developer CLI configuration")?,
    )
}

fn tools() -> Arc<dyn Executor> {
    Arc::new(process::Limited(Arc::new(process::Tool)))
}

fn powershell(tenant: String) -> Result<powershell::PowerShell, Failure> {
    powershell::PowerShell::new(tenant, tools())
}

fn interactive(identity: Identity) -> Result<browser::Browser> {
    let authority = authority_origin(identity.authority_host)?
        .unwrap_or_else(|| "https://login.microsoftonline.com".into());
    browser::Browser::new(
        &authority,
        identity.tenant_id,
        identity.client_id,
        new_http_client(None),
        Arc::new(|address| Box::pin(browser::open_browser(address))),
    )
    .map_err(|failure| anyhow!(failure.reason))
}

/// The environment selects a certificate or a password. This SDK does not
/// support them. A chain must stop here and not use another identity.
fn unsupported_environment() -> bool {
    let set = |key| env::var_os(key).is_some_and(|value| !value.is_empty());
    set("AZURE_TENANT_ID")
        && set("AZURE_CLIENT_ID")
        && !set("AZURE_CLIENT_SECRET")
        && (set("AZURE_CLIENT_CERTIFICATE_PATH") || set("AZURE_USERNAME") && set("AZURE_PASSWORD"))
}

/// `alone` is true when the chain has no other provider.
fn chained(kind: Kind, identity: &Identity, alone: bool) -> Result<Box<dyn Provider>, Failure> {
    // The errors of these constructors name variables, never their values.
    let library = |credential: Result<Arc<dyn TokenCredential>>, tool| {
        credential
            .map(|credential| Box::new(Library { credential, tool }) as Box<dyn Provider>)
            .map_err(|error| Failure::refused(format!("{error:#}")))
    };
    let tenant = identity.tenant_id.clone();
    let authority = identity.authority_host.clone();
    match kind {
        Kind::Environment if unsupported_environment() => Err(Failure::refused(
            "certificate and password sign-ins are not supported",
        )),
        // Only an absent credential permits fallback. Once its secret or token
        // file is configured, a constructor failure must stop the search.
        Kind::Environment if env::var_os("AZURE_CLIENT_SECRET").is_none() => {
            Err(Failure::unavailable("no environment secret"))
        }
        Kind::Environment => library(environment(authority, &tenant), false),
        Kind::WorkloadIdentity if env::var_os("AZURE_FEDERATED_TOKEN_FILE").is_none() => {
            Err(Failure::unavailable("no workload token file"))
        }
        Kind::WorkloadIdentity => library(
            workload(Identity {
                tenant_id: tenant,
                authority_host: authority,
                ..Default::default()
            }),
            false,
        ),
        // The host chooses its tenant. It cannot honor an explicit tenant pin.
        Kind::ManagedIdentity if !tenant.is_empty() => Err(Failure::unavailable(
            "managed identity cannot select a tenant",
        )),
        Kind::ManagedIdentity => {
            let client = match env::var("AZURE_CLIENT_ID") {
                Ok(client) if !client.is_empty() => client,
                Err(env::VarError::NotPresent) => String::new(),
                _ => return Err(Failure::refused("invalid AZURE_CLIENT_ID")),
            };
            Ok(Box::new(managed::ChainedManaged::new(
                client,
                new_http_client(None),
                !alone,
            )?))
        }
        Kind::AzureCli => library(cli(tenant, Some(tools())), true),
        Kind::AzureDeveloperCli => library(developer_cli(tenant, tools()), true),
        Kind::AzurePowerShell => Ok(Box::new(powershell(tenant)?)),
    }
}

fn default_azure(identity: &Identity) -> Result<Chain> {
    ensure!(
        identity.tenant_id.is_empty() || provider::valid_tenant(&identity.tenant_id),
        "invalid tenant ID"
    );
    let kinds = chain::selection(env::var_os("AZURE_TOKEN_CREDENTIALS").as_deref()).context(
        "AZURE_TOKEN_CREDENTIALS must be dev, prod or the name of a credential in the default chain",
    )?;
    let providers = kinds.iter().map(|&kind| {
        let provider = chained(kind, identity, kinds.len() == 1)
            .unwrap_or_else(|failure| Box::new(Unusable(failure)));
        (kind.name(), provider)
    });
    Ok(Chain::new(providers.collect()))
}

/// Build a webhook-only workload identity. Use [operator_factory] to pin
/// explicit settings separately from the requested connection.
///
/// # Errors
/// Rejects explicit settings, other modes and incomplete webhook configuration.
pub fn azure_credential(spec: CredentialSpec) -> Result<AsyncCredential> {
    ensure!(
        spec.mode == Mode::WorkloadIdentity,
        "unsupported Azure credential mode"
    );
    ensure!(
        spec.identity == Identity::default(),
        "explicit workload identity settings require operator configuration"
    );
    create(spec)
}

/// Pin the provider that the trusted spec names. `DefaultAzure` tries several
/// providers and `InteractiveBrowser` opens the browser of the host, so select
/// them only on a host where that is intended.
/// Supply the trusted spec from operator configuration, never from a caller's
/// connection string. The operator also controls the host environment and the
/// scheduler endpoint. Use this factory only with a trusted scheduler endpoint.
/// With a tenant pin, DefaultAzure refuses conflicting environment credentials
/// and skips managed identity. Direct Environment and ManagedIdentity use the
/// tenant of the environment and host respectively. The scheduler cannot select
/// a tenant, even when additional tenants are listed in the spec.
///
/// # Errors
/// Returns an error for unsupported modes or incomplete identity settings.
/// Token acquisition and projected file access occur only on RPC use.
pub fn operator_factory(
    trusted: CredentialSpec,
) -> impl FnOnce(CredentialSpec) -> Result<AsyncCredential> {
    move |requested| {
        ensure!(
            requested.identity.for_mode(requested.mode) == trusted,
            "credential settings do not match operator configuration"
        );
        create(trusted)
    }
}

fn create(spec: CredentialSpec) -> Result<AsyncCredential> {
    let identity = spec.identity;
    let library = |credential| {
        Arc::new(Library {
            credential,
            tool: false,
        })
    };
    let provider: Arc<dyn Provider> = match spec.mode {
        Mode::DefaultAzure => {
            Arc::new(default_azure(&identity).context("failed to create DefaultAzureCredential")?)
        }
        Mode::ManagedIdentity => library(
            managed::credential(identity.client_id, new_http_client(None))
                .context("the host has no supported managed identity endpoint")
                .context("failed to create ManagedIdentityCredential")?,
        ),
        Mode::WorkloadIdentity => {
            library(workload(identity).context("failed to create WorkloadIdentityCredential")?)
        }
        Mode::Environment => library(
            environment(identity.authority_host, "")
                .context("failed to create EnvironmentCredential")?,
        ),
        Mode::AzureCLI => library(cli(identity.tenant_id, None)?),
        Mode::AzurePowerShell => Arc::new(
            powershell(identity.tenant_id)
                .map_err(|failure| anyhow!(failure.reason))
                .context("failed to create AzurePowerShellCredential")?,
        ),
        Mode::InteractiveBrowser => Arc::new(
            interactive(identity).context("failed to create InteractiveBrowserCredential")?,
        ),
        mode @ (Mode::None | Mode::TokenCredential) => {
            bail!("unsupported Azure credential mode {mode:?}")
        }
    };
    Ok(Arc::new(move |scope| {
        let provider = Arc::clone(&provider);
        Box::pin(async move {
            let access = provider
                .token(&scope)
                .await
                .map_err(|failure| anyhow!("Azure token acquisition failed: {}", failure.reason))?;
            Ok(Token {
                expires_on: access.expires_on,
                value: access.value,
            })
        })
    }))
}
