//! Enqueue recovery of failed orchestrations with the DTS RewindInstance RPC.

use crate::{Client, RewindError, failure_details::InvalidArgument, wire::RewindInstanceRequest};
use anyhow::{Result, anyhow};
use std::future::pending;
use tonic::{Code, Status};

fn invalid(cause: anyhow::Error) -> anyhow::Error {
    let message = format!("invalid rewind argument: {cause}");
    anyhow::Error::new(InvalidArgument::from(cause))
        .context(RewindError::InvalidArgument)
        .context(message)
}

impl Client {
    /// Enqueue recovery of a failed orchestration.
    ///
    /// Success means DTS accepted the request. Observe recovery separately.
    /// `None` omits the audit reason and `Some(String::new())` sends an empty reason.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example(client: &mut durabletask::Client) -> anyhow::Result<()> {
    /// client.rewind("failed-instance", Some("dependency repaired".into())).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns [RewindError::InvalidArgument] for empty IDs and IDs starting with
    /// `@`. Authentication failures propagate. Service failures retain their
    /// [RewindError] category and [tonic::Status].
    pub async fn rewind(&mut self, id: &str, reason: Option<String>) -> Result<()> {
        self.rewind_with(
            id,
            |request| {
                request.reason = reason;
                Ok(())
            },
            pending(),
        )
        .await
    }

    /// Configure a rewind request and cancel its enqueue when a future resolves.
    ///
    /// Use [std::future::pending] when no cancellation signal is needed.
    /// Cancellation drops the in-flight RPC. A rewind already accepted by the
    /// service can still run. The client never automatically resends the request.
    ///
    /// # Errors
    /// In addition to [Self::rewind] errors, returns [RewindError::InvalidArgument]
    /// if configuration fails or changes the ID, and [RewindError::Cancelled]
    /// if the cancellation signal wins.
    pub async fn rewind_with(
        &mut self,
        id: &str,
        configure: impl FnOnce(&mut RewindInstanceRequest) -> Result<()> + Send,
        cancelled: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        if id.is_empty() {
            return Err(invalid(anyhow!("rewind instance ID cannot be empty")));
        }
        if id.starts_with('@') {
            return Err(invalid(anyhow!(
                "rewind does not support entity instance IDs"
            )));
        }
        let mut body = RewindInstanceRequest {
            instance_id: id.into(),
            reason: None,
        };
        configure(&mut body).map_err(invalid)?;
        if body.instance_id != id {
            return Err(invalid(anyhow!(
                "rewind options cannot change the instance ID"
            )));
        }

        tokio::select! {
            biased;
            _ = cancelled => Err(RewindError::rpc("rewind", Status::cancelled("caller cancelled rewind"), Some(Code::Cancelled))),
            result = async {
                let request = self.request(body).await?;
                let result = self.rpc.rewind_instance(request).await;
                self.finish("/TaskHubSidecarService/RewindInstance", result).map_err(|error| RewindError::service("rewind", error))?;
                Ok(())
            } => result,
        }
    }
}
