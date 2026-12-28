//! The contract that all sign-in types share.
use azure_core::credentials::TokenCredential;
use std::{borrow::Cow, sync::Arc};

pub(super) struct Access {
    pub(super) value: String,
    /// Absolute Unix seconds.
    pub(super) expires_on: u64,
}

/// Why a provider has no token. The reason must not contain a secret, a path,
/// a tenant or the output of a provider.
#[derive(Clone, Debug)]
pub(super) struct Failure {
    /// A chain asks its next provider only when this is true.
    pub(super) next: bool,
    pub(super) reason: Cow<'static, str>,
}

impl Failure {
    pub(super) fn unavailable(reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            next: true,
            reason: reason.into(),
        }
    }

    pub(super) fn refused(reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            next: false,
            reason: reason.into(),
        }
    }
}

#[tonic::async_trait]
pub(super) trait Provider: Send + Sync {
    async fn token(&self, scope: &str) -> Result<Access, Failure>;
}

fn plain(value: &str, punctuation: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || punctuation.contains(c))
}

/// Text that cannot leave a quoted argument of a command.
pub(super) fn valid_scope(scope: &str) -> bool {
    plain(scope, ".-_/:")
}

pub(super) fn valid_tenant(tenant: &str) -> bool {
    plain(tenant, ".-")
}

pub(super) async fn library_token(
    credential: &dyn TokenCredential,
    scope: &str,
) -> azure_core::Result<Access> {
    let token = credential.get_token(&[scope], None).await?;
    Ok(Access {
        value: token.token.secret().to_owned(),
        expires_on: u64::try_from(token.expires_on.unix_timestamp()).unwrap_or_default(),
    })
}

/// A credential of the Azure Identity crate.
pub(super) struct Library {
    pub(super) credential: Arc<dyn TokenCredential>,
    /// The credential runs a developer tool. A chain continues when it fails.
    pub(super) tool: bool,
}

#[tonic::async_trait]
impl Provider for Library {
    async fn token(&self, scope: &str) -> Result<Access, Failure> {
        if self.tool && !valid_scope(scope) {
            return Err(Failure::refused("invalid scope"));
        }
        library_token(&*self.credential, scope)
            .await
            .map_err(|_| Failure {
                next: self.tool,
                reason: "the token request failed".into(),
            })
    }
}
