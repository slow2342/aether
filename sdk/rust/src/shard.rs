use crate::pb;
use tonic::Request;

/// Client for data sharding operations.
pub struct ShardClient<T = tonic::transport::Channel> {
    inner: pb::aether_shard_client::AetherShardClient<T>,
}

impl<T> ShardClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_shard_client::AetherShardClient::new(inner),
        }
    }

    /// Find the region owning a key.
    pub async fn get_region(
        &self,
        key: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::GetRegionResponse> {
        let resp = self
            .inner
            .clone()
            .get_region(Request::new(pb::GetRegionRequest { key: key.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// List all regions.
    pub async fn list_regions(&self) -> crate::Result<pb::ListRegionsResponse> {
        let resp = self
            .inner
            .clone()
            .list_regions(Request::new(pb::ListRegionsRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Split a region at the given key.
    pub async fn split_region(
        &self,
        region_id: u64,
        split_key: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::SplitRegionResponse> {
        let resp = self
            .inner
            .clone()
            .split_region(Request::new(pb::SplitRegionRequest {
                region_id,
                split_key: split_key.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }
}
