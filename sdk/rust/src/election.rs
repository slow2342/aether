use crate::pb;
use tonic::{Request, Streaming};

/// Client for leader election operations.
pub struct ElectionClient<T = tonic::transport::Channel> {
    inner: pb::aether_election_client::AetherElectionClient<T>,
}

impl<T> ElectionClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_election_client::AetherElectionClient::new(inner),
        }
    }

    /// Campaign for leadership. Blocks until elected.
    pub async fn campaign(
        &self,
        name: impl Into<Vec<u8>>,
        lease_id: i64,
        value: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::CampaignResponse> {
        let resp = self
            .inner
            .clone()
            .campaign(Request::new(pb::CampaignRequest {
                name: name.into(),
                lease_id,
                value: value.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Query the current leader of an election.
    pub async fn leader(&self, name: impl Into<Vec<u8>>) -> crate::Result<pb::LeaderResponse> {
        let resp = self
            .inner
            .clone()
            .leader(Request::new(pb::LeaderRequest { name: name.into() }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Voluntarily resign from leadership.
    pub async fn resign(
        &self,
        leader_key: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::ResignResponse> {
        let resp = self
            .inner
            .clone()
            .resign(Request::new(pb::ResignRequest {
                leader_key: leader_key.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Observe leadership changes as a stream.
    pub async fn observe(&self, name: impl Into<Vec<u8>>) -> crate::Result<ObserveStream> {
        let stream = self
            .inner
            .clone()
            .observe(Request::new(pb::ObserveRequest { name: name.into() }))
            .await?
            .into_inner();
        Ok(ObserveStream { inner: stream })
    }
}

/// Stream of leadership change notifications.
pub struct ObserveStream {
    inner: Streaming<pb::ObserveResponse>,
}

impl ObserveStream {
    /// Receive the next leadership change notification.
    pub async fn recv(&mut self) -> crate::Result<Option<pb::ObserveResponse>> {
        use futures::StreamExt;
        match self.inner.next().await {
            Some(Ok(resp)) => Ok(Some(resp)),
            Some(Err(e)) => Err(crate::Error::Grpc(e)),
            None => Ok(None),
        }
    }
}
