use crate::pb;
use tonic::Request;

/// Client for distributed lock operations.
pub struct LockClient<T = tonic::transport::Channel> {
    inner: pb::aether_lock_client::AetherLockClient<T>,
}

impl<T> LockClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_lock_client::AetherLockClient::new(inner),
        }
    }

    /// Acquire a distributed lock with the given name and lease.
    pub async fn lock(
        &self,
        name: impl Into<Vec<u8>>,
        lease_id: i64,
    ) -> crate::Result<pb::LockResponse> {
        let resp = self
            .inner
            .clone()
            .lock(Request::new(pb::LockRequest {
                name: name.into(),
                lease_id,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Release a distributed lock by key.
    pub async fn unlock(&self, key: impl Into<Vec<u8>>) -> crate::Result<pb::UnlockResponse> {
        let resp = self
            .inner
            .clone()
            .unlock(Request::new(pb::UnlockRequest { key: key.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Query information about a lock.
    pub async fn query(&self, name: impl Into<Vec<u8>>) -> crate::Result<pb::LockQueryResponse> {
        let resp = self
            .inner
            .clone()
            .lock_query(Request::new(pb::LockQueryRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }
}
