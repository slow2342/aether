use crate::pb;
use tonic::Request;

/// Client for distributed barrier operations.
pub struct BarrierClient<T = tonic::transport::Channel> {
    inner: pb::aether_barrier_client::AetherBarrierClient<T>,
}

impl<T> BarrierClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_barrier_client::AetherBarrierClient::new(inner),
        }
    }

    /// Create and hold a barrier. Other callers will block until released.
    pub async fn create(
        &self,
        name: impl Into<Vec<u8>>,
        lease_id: i64,
    ) -> crate::Result<pb::BarrierCreateResponse> {
        let resp = self
            .inner
            .clone()
            .create(Request::new(pb::BarrierCreateRequest {
                name: name.into(),
                lease_id,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Release the barrier, unblocking all waiters.
    pub async fn release(
        &self,
        name: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::BarrierReleaseResponse> {
        let resp = self
            .inner
            .clone()
            .release(Request::new(pb::BarrierReleaseRequest {
                name: name.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Query whether the barrier is currently held.
    pub async fn query(&self, name: impl Into<Vec<u8>>) -> crate::Result<pb::BarrierQueryResponse> {
        let resp = self
            .inner
            .clone()
            .query(Request::new(pb::BarrierQueryRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }
}
