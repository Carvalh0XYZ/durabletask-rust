//! Sign in as the user of the Azure PowerShell module.
use super::provider::{Access, Failure, Provider, valid_scope, valid_tenant};
use azure_identity::Executor;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::{ffi::OsStr, io, sync::Arc};
use tokio::sync::Mutex;

const SHELLS: &[&str] = if cfg!(windows) {
    &["pwsh.exe", "powershell.exe"]
} else {
    &["pwsh"]
};
const NO_MODULE: &str = "Az.Accounts module not found";
/// Versions 2.17 to 4 return a protected token only on request. Later versions
/// always return one. The last step writes a plain token for all versions.
const SCRIPT: &str = "
$ErrorActionPreference = 'Stop'
$module = Import-Module Az.Accounts -MinimumVersion 2.2.0 -PassThru -ErrorAction SilentlyContinue
if (-not $module) { Write-Error 'Az.Accounts module not found' }
$request = @{ ResourceUrl = $resource; WarningAction = 'Ignore' }
if ($tenant) { $request['TenantId'] = $tenant }
if ($module.Version -ge [version]'2.17.0' -and $module.Version -lt [version]'5.0.0') {
    $request['AsSecureString'] = $true
}
$answer = Get-AzAccessToken @request
$token = $answer.Token
if ($token -is [System.Security.SecureString]) {
    $token = (New-Object System.Net.NetworkCredential('', $token)).Password
}
@{ Token = $token; ExpiresOn = $answer.ExpiresOn.ToUnixTimeSeconds() } | ConvertTo-Json -Compress
";

#[derive(serde::Deserialize)]
struct Answer {
    #[serde(rename = "Token")]
    token: String,
    #[serde(rename = "ExpiresOn")]
    expires_on: u64,
}

pub(super) struct PowerShell {
    tenant: String,
    executor: Arc<dyn Executor>,
    turn: Mutex<()>,
}

impl PowerShell {
    /// An empty tenant selects the default tenant of the signed-in user.
    pub(super) fn new(tenant: String, executor: Arc<dyn Executor>) -> Result<Self, Failure> {
        if !tenant.is_empty() && !valid_tenant(&tenant) {
            return Err(Failure::unavailable("invalid tenant ID"));
        }
        Ok(Self {
            tenant,
            executor,
            turn: Mutex::new(()),
        })
    }
}

#[tonic::async_trait]
impl Provider for PowerShell {
    async fn token(&self, scope: &str) -> Result<Access, Failure> {
        if !valid_scope(scope) {
            return Err(Failure::refused("invalid scope"));
        }
        // The command accepts a resource, not a scope.
        let resource = scope.strip_suffix("/.default").unwrap_or(scope);
        let script = format!(
            "$resource = '{resource}'\n$tenant = '{}'\n{SCRIPT}",
            self.tenant
        );
        let encoded = STANDARD.encode(
            script
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect::<Vec<_>>(),
        );
        let args = [
            "-NoProfile",
            "-NonInteractive",
            "-OutputFormat",
            "Text",
            "-EncodedCommand",
            &encoded,
        ]
        .map(OsStr::new);
        let _turn = self.turn.lock().await;
        let mut result = Err(io::Error::from(io::ErrorKind::NotFound));
        for shell in SHELLS {
            result = self.executor.run(OsStr::new(shell), &args).await;
            if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::NotFound) {
                break;
            }
        }
        let output = result.map_err(|error| {
            Failure::unavailable(match error.kind() {
                io::ErrorKind::NotFound => "PowerShell not found on PATH",
                io::ErrorKind::TimedOut => "PowerShell did not answer in time",
                _ => "PowerShell could not run",
            })
        })?;
        if !output.status.success() {
            let message = String::from_utf8_lossy(&output.stderr);
            return Err(Failure::unavailable(if message.contains(NO_MODULE) {
                NO_MODULE
            } else if message.contains("Connect-AzAccount") {
                "run Connect-AzAccount to sign in"
            } else {
                "Azure PowerShell refused the request"
            }));
        }
        serde_json::from_slice::<Answer>(&output.stdout)
            .ok()
            .filter(|answer| !answer.token.is_empty() && answer.expires_on > 0)
            .map(|answer| Access {
                value: answer.token,
                expires_on: answer.expires_on,
            })
            .ok_or_else(|| Failure::unavailable("Azure PowerShell returned no valid token"))
    }
}
