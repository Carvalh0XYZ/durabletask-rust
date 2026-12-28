//! Ask several providers in a fixed order and keep the first that succeeds.
use super::provider::{Access, Failure, Provider};
use std::{ffi::OsStr, fmt::Write as _, sync::OnceLock};
use tokio::sync::Mutex;

#[derive(Clone, Copy, Debug)]
pub(super) enum Kind {
    Environment,
    WorkloadIdentity,
    ManagedIdentity,
    AzureCli,
    AzureDeveloperCli,
    AzurePowerShell,
}

const ORDER: [Kind; 6] = [
    Kind::Environment,
    Kind::WorkloadIdentity,
    Kind::ManagedIdentity,
    Kind::AzureCli,
    Kind::AzureDeveloperCli,
    Kind::AzurePowerShell,
];

impl Kind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Environment => "EnvironmentCredential",
            Self::WorkloadIdentity => "WorkloadIdentityCredential",
            Self::ManagedIdentity => "ManagedIdentityCredential",
            Self::AzureCli => "AzureCLICredential",
            Self::AzureDeveloperCli => "AzureDeveloperCLICredential",
            Self::AzurePowerShell => "AzurePowerShellCredential",
        }
    }
}

/// Select providers from the value of `AZURE_TOKEN_CREDENTIALS`. The two groups
/// are case-sensitive, the names are not. An empty value is invalid.
pub(super) fn selection(value: Option<&OsStr>) -> Option<&'static [Kind]> {
    let Some(value) = value else {
        return Some(&ORDER);
    };
    match value.to_str()? {
        "prod" => Some(&ORDER[..3]),
        "dev" => Some(&ORDER[3..]),
        name => ORDER
            .iter()
            .position(|kind| kind.name().eq_ignore_ascii_case(name))
            .map(|index| &ORDER[index..=index]),
    }
}

/// A provider that could not be built. It reports why when the chain asks it.
pub(super) struct Unusable(pub(super) Failure);

#[tonic::async_trait]
impl Provider for Unusable {
    async fn token(&self, _: &str) -> Result<Access, Failure> {
        Err(self.0.clone())
    }
}

pub(super) struct Chain {
    providers: Vec<(&'static str, Box<dyn Provider>)>,
    chosen: OnceLock<usize>,
    turn: Mutex<()>,
}

impl Chain {
    pub(super) fn new(providers: Vec<(&'static str, Box<dyn Provider>)>) -> Self {
        Self {
            providers,
            chosen: OnceLock::new(),
            turn: Mutex::new(()),
        }
    }

    /// The provider that already succeeded. The chain never leaves it.
    fn chosen(&self) -> Option<&dyn Provider> {
        self.chosen.get().map(|&index| &*self.providers[index].1)
    }
}

#[tonic::async_trait]
impl Provider for Chain {
    async fn token(&self, scope: &str) -> Result<Access, Failure> {
        if let Some(provider) = self.chosen() {
            return provider.token(scope).await;
        }
        // One caller searches. The others then use the provider that it found.
        let turn = self.turn.lock().await;
        if let Some(provider) = self.chosen() {
            drop(turn);
            return provider.token(scope).await;
        }
        let mut reason = String::from("no provider has a token");
        let mut next = true;
        for (index, (name, provider)) in self.providers.iter().enumerate() {
            match provider.token(scope).await {
                Ok(access) => {
                    self.chosen.get_or_init(|| index);
                    return Ok(access);
                }
                Err(failure) => {
                    let _ = write!(reason, "; {name}: {}", failure.reason);
                    next = failure.next;
                    if !next {
                        break;
                    }
                }
            }
        }
        Err(Failure {
            next,
            reason: reason.into(),
        })
    }
}
