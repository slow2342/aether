use crate::pb;
use futures::StreamExt;
use std::time::Duration;
use tonic::{Request, Streaming};

pub use crate::keep_alive::KeepAliveHandle;

/// Client for session management operations.
pub struct SessionClient<T = tonic::transport::Channel> {
    inner: pb::aether_session_client::AetherSessionClient<T>,
}

impl<T> SessionClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_session_client::AetherSessionClient::new(inner),
        }
    }

    /// Create a new session with the requested TTL.
    pub async fn create(&self, ttl: i64) -> crate::Result<pb::SessionCreateResponse> {
        let resp = self
            .inner
            .clone()
            .create(Request::new(pb::SessionCreateRequest { ttl }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Close a session and delete all attached keys.
    pub async fn close(&self, id: i64) -> crate::Result<pb::SessionCloseResponse> {
        let resp = self
            .inner
            .clone()
            .close(Request::new(pb::SessionCloseRequest { id }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Query session information.
    pub async fn query(&self, id: i64) -> crate::Result<pb::SessionQueryResponse> {
        let resp = self
            .inner
            .clone()
            .query(Request::new(pb::SessionQueryRequest { id }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Open a keep-alive stream for a session.
    pub async fn keep_alive(&self, id: i64) -> crate::Result<SessionKeepAlive> {
        let (tx, rx) = tokio::sync::mpsc::channel(128);
        let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);

        let inbound = self
            .inner
            .clone()
            .keep_alive(Request::new(outbound))
            .await?
            .into_inner();

        Ok(SessionKeepAlive { tx, inbound, id })
    }

    /// Start a background keep-alive task that periodically renews the session.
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
            move || pb::SessionKeepAliveRequest { id },
            on_error,
        ))
    }
}

/// A session keep-alive stream.
pub struct SessionKeepAlive {
    tx: tokio::sync::mpsc::Sender<pb::SessionKeepAliveRequest>,
    inbound: Streaming<pb::SessionKeepAliveResponse>,
    id: i64,
}

impl SessionKeepAlive {
    /// Send a keep-alive request.
    pub async fn send(&self) -> crate::Result<()> {
        self.tx
            .send(pb::SessionKeepAliveRequest { id: self.id })
            .await
            .map_err(|_| crate::Error::Grpc(tonic::Status::internal("keep-alive stream closed")))
    }

    /// Receive a keep-alive response.
    pub async fn recv(&mut self) -> crate::Result<Option<pb::SessionKeepAliveResponse>> {
        match self.inbound.next().await {
            Some(Ok(resp)) => Ok(Some(resp)),
            Some(Err(e)) => Err(crate::Error::Grpc(e)),
            None => Ok(None),
        }
    }
}
