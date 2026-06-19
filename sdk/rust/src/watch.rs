use crate::pb;
use tonic::{Request, Streaming};

/// Client for watch operations.
pub struct WatchClient<T = tonic::transport::Channel> {
    inner: pb::aether_watch_client::AetherWatchClient<T>,
}

impl<T> WatchClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_watch_client::AetherWatchClient::new(inner),
        }
    }

    /// Create a bidirectional watch stream.
    pub async fn watch(&self) -> crate::Result<WatchStream> {
        let (tx, rx) = tokio::sync::mpsc::channel(128);
        let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);

        let inbound = self
            .inner
            .clone()
            .watch(Request::new(outbound))
            .await?
            .into_inner();

        Ok(WatchStream { tx, inbound })
    }
}

/// A bidirectional watch stream.
pub struct WatchStream {
    tx: tokio::sync::mpsc::Sender<pb::WatchRequest>,
    inbound: Streaming<pb::WatchResponse>,
}

impl WatchStream {
    /// Send a watch create request.
    ///
    /// The server responds asynchronously via [`recv`](Self::recv).
    /// Call `recv` after `create` to obtain the `watch_id` from the response.
    pub async fn create(&self, req: pb::WatchCreateRequest) -> crate::Result<()> {
        let req = pb::WatchRequest {
            request: Some(pb::watch_request::Request::Create(req)),
        };
        self.tx
            .send(req)
            .await
            .map_err(|_| crate::Error::Grpc(tonic::Status::internal("watch stream closed")))
    }

    /// Cancel a watch by ID.
    pub async fn cancel(&self, watch_id: i64) -> crate::Result<()> {
        let req = pb::WatchRequest {
            request: Some(pb::watch_request::Request::Cancel(pb::WatchCancelRequest {
                watch_id,
            })),
        };
        self.tx
            .send(req)
            .await
            .map_err(|_| crate::Error::Grpc(tonic::Status::internal("watch stream closed")))
    }

    /// Receive the next watch response.
    pub async fn recv(&mut self) -> crate::Result<Option<pb::WatchResponse>> {
        use futures::StreamExt;
        match self.inbound.next().await {
            Some(Ok(resp)) => Ok(Some(resp)),
            Some(Err(e)) => Err(crate::Error::Grpc(e)),
            None => Ok(None),
        }
    }
}
