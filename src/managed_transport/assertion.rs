//! Read the operator's projected assertion only when Azure refreshes a token.
use azure_core::{Error, error::ErrorKind, http::ClientMethodOptions};
use azure_identity::ClientAssertion;
use std::{fmt, path::PathBuf};

pub(super) struct ProjectedAssertion(pub(super) PathBuf);

impl fmt::Debug for ProjectedAssertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProjectedAssertion")
    }
}

#[tonic::async_trait]
impl ClientAssertion for ProjectedAssertion {
    async fn secret(&self, _: Option<ClientMethodOptions<'_>>) -> azure_core::Result<String> {
        let path = self.0.clone();
        tokio::task::spawn_blocking(move || std::fs::read_to_string(path))
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Error::with_message(ErrorKind::Credential, "projected assertion unavailable")
            })
    }
}
