use crate::pb;
use futures::StreamExt;
use std::time::Duration;
use tonic::{Request, Streaming};

pub use crate::keep_alive::KeepAliveHandle;

/// Client for lease management operations.
pub struct LeaseClient<T = tonic::transport::Channel> {
    inner: pb::aether_lease_client::AetherLeaseClient<T>,
}

impl<T> LeaseClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_lease_client::AetherLeaseClient::new(inner),
        }
    }

    /// Create a new lease with the given TTL in seconds.
    pub async fn grant(&self, ttl: i64) -> crate::Result<pb::LeaseGrantResponse> {
        let resp = self
            .inner
            .clone()
            .lease_grant(Request::new(pb::LeaseGrantRequest { ttl }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Revoke a lease and delete all attached keys.
    pub async fn revoke(&self, id: i64) -> crate::Result<pb::LeaseRevokeResponse> {
        let resp = self
            .inner
            .clone()
            .lease_revoke(Request::new(pb::LeaseRevokeRequest { id }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Query the remaining TTL of a lease.
    pub async fn time_to_live(
        &self,
        id: i64,
        keys: bool,
    ) -> crate::Result<pb::LeaseTimeToLiveResponse> {
        let resp = self
            .inner
            .clone()
            .lease_time_to_live(Request::new(pb::LeaseTimeToLiveRequest { id, keys }))
            .await?;
        Ok(resp.into_inner())
    }

    /// List all active leases.
    pub async fn leases(&self) -> crate::Result<pb::LeaseLeasesResponse> {
        let resp = self
            .inner
            .clone()
            .lease_leases(Request::new(pb::LeaseLeasesRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Open a keep-alive stream for a lease.
    pub async fn keep_alive(&self, id: i64) -> crate::Result<LeaseKeepAlive> {
        let (tx, rx) = tokio::sync::mpsc::channel(128);
        let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);

        let inbound = self
            .inner
            .clone()
            .lease_keep_alive(Request::new(outbound))
            .await?
            .into_inner();

        Ok(LeaseKeepAlive { tx, inbound, id })
    }

    /// Start a background keep-alive task that periodically renews the lease.
    ///
    /// Returns a [`KeepAliveHandle`] that stops the task when dropped.
    /// Call [`KeepAliveHandle::stop`] to gracefully shut down and await the task.
    pub async fn start_keep_alive(
        &self,
        id: i64,
        interval: Duration,
        on_error: Option<Box<dyn Fn(crate::Error) + Send + 'static>>,
    ) -> crate::Result<KeepAliveHandle> {
        if interval.is_zero() {
            return Err(crate::Error::InvalidArgument(
                "keepalive interval must be non-zero".to_string(),
            ));
        }

        let ka = self.keep_alive(id).await?;
        Ok(crate::keep_alive::spawn(
            ka.tx,
            ka.inbound,
            interval,
            move || pb::LeaseKeepAliveRequest { id },
            on_error,
        ))
    }
}

/// A lease keep-alive stream.
pub struct LeaseKeepAlive {
    tx: tokio::sync::mpsc::Sender<pb::LeaseKeepAliveRequest>,
    inbound: Streaming<pb::LeaseKeepAliveResponse>,
    id: i64,
}

impl LeaseKeepAlive {
    /// Send a keep-alive request.
    pub async fn send(&self) -> crate::Result<()> {
        self.tx
            .send(pb::LeaseKeepAliveRequest { id: self.id })
            .await
            .map_err(|_| crate::Error::Grpc(tonic::Status::internal("keep-alive stream closed")))
    }

    /// Receive a keep-alive response.
    pub async fn recv(&mut self) -> crate::Result<Option<pb::LeaseKeepAliveResponse>> {
        match self.inbound.next().await {
            Some(Ok(resp)) => Ok(Some(resp)),
            Some(Err(e)) => Err(crate::Error::Grpc(e)),
            None => Ok(None),
        }
    }
}
