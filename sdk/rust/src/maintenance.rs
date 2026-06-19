use crate::pb;
use tonic::Request;

/// Client for cluster maintenance operations.
pub struct MaintenanceClient<T = tonic::transport::Channel> {
    inner: pb::aether_maintenance_client::AetherMaintenanceClient<T>,
}

impl<T> MaintenanceClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_maintenance_client::AetherMaintenanceClient::new(inner),
        }
    }

    /// Trigger storage defragmentation.
    pub async fn defrag(&self) -> crate::Result<pb::DefragResponse> {
        let resp = self
            .inner
            .clone()
            .defrag(Request::new(pb::DefragRequest {}))
            .await?;
        Ok(resp.into_inner())
    }

    /// Manage cluster alarms.
    pub async fn alarm(
        &self,
        action: pb::AlarmAction,
        alarm_type: pb::AlarmType,
        member_id: u64,
    ) -> crate::Result<pb::AlarmResponse> {
        let resp = self
            .inner
            .clone()
            .alarm(Request::new(pb::AlarmRequest {
                action: action.into(),
                alarm: alarm_type.into(),
                member_id,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Get node status.
    pub async fn status(&self) -> crate::Result<pb::StatusResponse> {
        let resp = self
            .inner
            .clone()
            .status(Request::new(pb::StatusRequest {}))
            .await?;
        Ok(resp.into_inner())
    }
}
