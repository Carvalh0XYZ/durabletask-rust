//! Managed identity as one provider of a chain.
use super::provider::{Access, Failure, Provider, library_token};
use azure_core::{
    error::ErrorKind,
    http::{ClientOptions, HttpClient, Method, Request, StatusCode, Transport, Url},
};
use azure_identity::{ManagedIdentityCredential, ManagedIdentityCredentialOptions, UserAssignedId};
use std::{
    env,
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const METADATA: &str = "http://169.254.169.254/metadata/identity/oauth2/token";
const PROBE_LIMIT: Duration = Duration::from_secs(1);

/// Without a client ID, sign in as the system-assigned identity of the host.
/// Returns nothing when the host type has no support.
pub(super) fn credential(
    client: String,
    http: Arc<dyn HttpClient>,
) -> Option<Arc<ManagedIdentityCredential>> {
    ManagedIdentityCredential::new(Some(ManagedIdentityCredentialOptions {
        user_assigned_id: (!client.is_empty()).then_some(UserAssignedId::ClientId(client)),
        client_options: ClientOptions {
            transport: Some(Transport::new(http)),
            ..Default::default()
        },
    }))
    .ok()
}

pub(super) struct ChainedManaged {
    credential: Arc<ManagedIdentityCredential>,
    http: Arc<dyn HttpClient>,
    user_assigned: bool,
    /// The host has no identity endpoint of its own. The credential then uses
    /// the metadata service of virtual machines, which can be absent.
    metadata: bool,
    probe: AtomicBool,
}

impl ChainedManaged {
    /// `probe` asks whether the metadata service exists before the first token
    /// request. Without that service a token request takes more than a minute.
    pub(super) fn new(
        client: String,
        http: Arc<dyn HttpClient>,
        probe: bool,
    ) -> Result<Self, Failure> {
        let user_assigned = !client.is_empty();
        // The library uses the same two variables to select the endpoint.
        let metadata =
            env::var("IDENTITY_ENDPOINT").is_err() || env::var("IDENTITY_HEADER").is_err();
        Ok(Self {
            credential: credential(client, Arc::clone(&http)).ok_or_else(|| {
                Failure::refused("the managed identity endpoint of this host is not supported")
            })?,
            http,
            user_assigned,
            metadata,
            probe: AtomicBool::new(probe && metadata),
        })
    }

    /// Any answer shows that the service exists. The request has no metadata
    /// header, so the service cannot answer with a token.
    async fn reachable(&self) -> bool {
        let Ok(url) = Url::parse(METADATA) else {
            return false;
        };
        let request = Request::new(url, Method::Get);
        matches!(
            tokio::time::timeout(PROBE_LIMIT, self.http.execute_request(&request)).await,
            Ok(Ok(_))
        )
    }

    fn failure(&self, error: &azure_core::Error) -> Failure {
        let refused = Failure::refused("the token request failed");
        if !self.metadata {
            return refused;
        }
        let mut cause: Option<&(dyn Error + 'static)> = Some(error);
        while let Some(error) = cause {
            match error
                .downcast_ref::<azure_core::Error>()
                .map(azure_core::Error::kind)
            {
                // Something else, such as a proxy, listens on this address.
                Some(ErrorKind::DataConversion) => {
                    return Failure::unavailable("unexpected answer from the metadata service");
                }
                Some(ErrorKind::HttpResponse {
                    status: StatusCode::BadRequest,
                    ..
                }) => {
                    return if self.user_assigned {
                        Failure::refused("the host does not have the requested identity")
                    } else {
                        Failure::unavailable("the host has no system-assigned identity")
                    };
                }
                // A container host can answer for an absent metadata service.
                Some(ErrorKind::HttpResponse {
                    status: StatusCode::Forbidden,
                    raw_response: Some(response),
                    ..
                }) if String::from_utf8_lossy(response.body()).contains("unreachable") => {
                    return Failure::unavailable("the metadata service is unreachable");
                }
                _ => cause = error.source(),
            }
        }
        refused
    }
}

#[tonic::async_trait]
impl Provider for ChainedManaged {
    async fn token(&self, scope: &str) -> Result<Access, Failure> {
        if self.probe.load(Ordering::Relaxed) {
            if !self.reachable().await {
                return Err(Failure::unavailable("the metadata service did not answer"));
            }
            self.probe.store(false, Ordering::Relaxed);
        }
        library_token(&*self.credential, scope)
            .await
            .map_err(|error| self.failure(&error))
    }
}
