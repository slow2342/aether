use crate::pb;
use tonic::Request;

/// Client for cluster membership operations.
pub struct ClusterClient<T = tonic::transport::Channel> {
    inner: pb::aether_cluster_client::AetherClusterClient<T>,
}

impl<T> ClusterClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_cluster_client::AetherClusterClient::new(inner),
        }
    }

    /// List all cluster members.
    pub async fn member_list(&self) -> crate::Result<pb::MemberListResponse> {
        let resp = self
            .inner
            .clone()
            .member_list(Request::new(pb::MemberListRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Add a new member to the cluster.
    pub async fn member_add(
        &self,
        addr: impl Into<String>,
        is_learner: bool,
    ) -> crate::Result<pb::MemberAddResponse> {
        let resp = self
            .inner
            .clone()
            .member_add(Request::new(pb::MemberAddRequest {
                addr: addr.into(),
                is_learner,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Remove a member from the cluster.
    pub async fn member_remove(&self, id: u64) -> crate::Result<pb::MemberRemoveResponse> {
        let resp = self
            .inner
            .clone()
            .member_remove(Request::new(pb::MemberRemoveRequest { id }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Promote a learner to a voter.
    pub async fn member_promote(&self, id: u64) -> crate::Result<pb::MemberPromoteResponse> {
        let resp = self
            .inner
            .clone()
            .member_promote(Request::new(pb::MemberPromoteRequest { id }))
            .await?;
        Ok(resp.into_inner())
    }
}
