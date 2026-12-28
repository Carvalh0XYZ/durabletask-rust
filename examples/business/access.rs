//! Targets and sign-in methods of the proof. None of them is part of the SDK.

use anyhow::{Context as _, Result, bail, ensure};
use azure_core::credentials::TokenCredential;
use azure_identity::{AzureCliCredential, ManagedIdentityCredential};
use durabletask::{
    Client,
    resource_id::{AsyncCredential, Options, Role, Token},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs,
    io::Write as _,
    os::unix::fs::OpenOptionsExt as _,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const SCOPE: &str = "https://durabletask.io/.default";
/// The SDK refreshes a scheduler token this long before its end.
const REFRESH_BUFFER: u64 = 300;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Access {
    Emulator,
    AzureCli,
    ManagedIdentity,
    /// A short-lived token that the controller wrote for a worker on another host.
    TokenFile(PathBuf),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Target {
    /// HTTPS origin, or the loopback port of the emulator.
    pub endpoint: String,
    pub hub: String,
    pub access: Access,
}

pub fn now() -> u64 {
    // Fail closed on an invalid clock. No token can outlive u64::MAX.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(u64::MAX, |d| d.as_secs())
}

async fn acquire(access: &Access) -> Result<Token> {
    let identity: Arc<dyn TokenCredential> = match access {
        Access::AzureCli => AzureCliCredential::new(None)?,
        Access::ManagedIdentity => ManagedIdentityCredential::new(None)?,
        Access::TokenFile(path) => {
            let saved: serde_json::Value = serde_json::from_str(&fs::read_to_string(path)?)?;
            return Ok(Token {
                value: saved["value"].as_str().context("no token")?.into(),
                expires_on: saved["expires_on"].as_u64().context("no token end")?,
            });
        }
        Access::Emulator => bail!("the emulator takes no token"),
    };
    let token = identity.get_token(&[SCOPE], None).await?;
    Ok(Token {
        expires_on: token.expires_on.unix_timestamp().try_into()?,
        value: token.token.secret().to_owned(),
    })
}

impl Target {
    /// Accept only a reserved test hub on the normal origin of the service.
    pub fn confirm(&self, confirmation: &str) -> Result<()> {
        let host = self
            .endpoint
            .strip_prefix("https://")
            .and_then(|v| v.strip_suffix(".durabletask.io"))
            .context("expected the normal Azure origin")?;
        let label = |v: &str| {
            !v.is_empty()
                && v.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        ensure!(
            host.split_once('.')
                .is_some_and(|(name, region)| label(name) && label(region)),
            "invalid origin"
        );
        let suffix = self
            .hub
            .strip_prefix("dtsproof")
            .context("test hub required")?;
        ensure!(
            suffix.len() == 12
                && suffix
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "invalid test hub"
        );
        ensure!(
            confirmation == format!("business-uat:{}/{}", self.endpoint, self.hub),
            "expected a confirmation for this target"
        );
        Ok(())
    }

    pub fn is_emulator(&self) -> bool {
        matches!(self.access, Access::Emulator)
    }

    /// Connect as a client, or as the named worker. `refresh` receives the
    /// result of each token request. With `fail_refresh`, the first token claims
    /// an early end and the next three requests fail.
    pub async fn connect(
        &self,
        worker: Option<&str>,
        fail_refresh: bool,
        refresh: impl Fn(bool) + Send + Sync + 'static,
    ) -> Result<Client> {
        if self.is_emulator() {
            return Client::emulator(self.endpoint.parse()?, &self.hub).await;
        }
        let access = self.access.clone();
        let calls = Arc::new(AtomicU32::new(0));
        let refresh = Arc::new(refresh);
        let credential: AsyncCredential = Arc::new(move |scope| {
            let (access, calls, refresh) = (access.clone(), calls.clone(), refresh.clone());
            Box::pin(async move {
                ensure!(scope == SCOPE, "unexpected token scope");
                let call = calls.fetch_add(1, SeqCst);
                if fail_refresh && (1..=3).contains(&call) {
                    refresh(false);
                    bail!("injected token failure");
                }
                let mut token = acquire(&access).await?;
                if fail_refresh && call == 0 {
                    token.expires_on = token.expires_on.min(now() + REFRESH_BUFFER + 5);
                }
                refresh(true);
                Ok(token)
            })
        });
        let role = worker.map_or(Role::Client, |id| Role::Worker(id.into()));
        let scheduler = Options::with_credential(&self.endpoint, &self.hub, None, credential)
            .prepare(None, |_| bail!("no other credential"))?
            .rpc(role, Arc::new(now))?;
        Client::scheduler(scheduler).await
    }

    /// Write a token for a worker that has no sign-in of its own.
    pub async fn lend_token(&self, path: &Path) -> Result<()> {
        let token = acquire(&self.access).await?;
        ensure!(
            token.expires_on > now() + 1200,
            "the token ends too soon for a second host"
        );
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(
            json!({"value": token.value, "expires_on": token.expires_on})
                .to_string()
                .as_bytes(),
        )?;
        Ok(())
    }
}
