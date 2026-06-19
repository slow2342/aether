use crate::pb;
use tonic::Request;

/// Client for distributed FIFO queue operations.
pub struct QueueClient<T = tonic::transport::Channel> {
    inner: pb::aether_queue_client::AetherQueueClient<T>,
}

impl<T> QueueClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_queue_client::AetherQueueClient::new(inner),
        }
    }

    /// Add an item to the named queue.
    pub async fn enqueue(
        &self,
        name: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::QueueEnqueueResponse> {
        let resp = self
            .inner
            .clone()
            .enqueue(Request::new(pb::QueueEnqueueRequest {
                name: name.into(),
                value: value.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Remove and return the front item from the named queue.
    pub async fn dequeue(
        &self,
        name: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::QueueDequeueResponse> {
        let resp = self
            .inner
            .clone()
            .dequeue(Request::new(pb::QueueDequeueRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Peek at the front item without removing it.
    pub async fn peek(&self, name: impl Into<Vec<u8>>) -> crate::Result<pb::QueuePeekResponse> {
        let resp = self
            .inner
            .clone()
            .peek(Request::new(pb::QueuePeekRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }
}
