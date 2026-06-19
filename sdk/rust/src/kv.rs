use crate::pb;
use tonic::Request;

/// Client for key-value operations.
pub struct KvClient<T = tonic::transport::Channel> {
    inner: pb::aether_kv_client::AetherKvClient<T>,
}

impl<T> KvClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: pb::aether_kv_client::AetherKvClient::new(inner),
        }
    }

    /// Put a key-value pair into the store.
    pub async fn put(
        &self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::PutResponse> {
        let resp = self
            .inner
            .clone()
            .put(Request::new(pb::PutRequest {
                key: key.into(),
                value: value.into(),
                lease: 0,
                prev_kv: false,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Create a [`PutBuilder`] for a Put request with optional parameters.
    pub fn put_builder(&self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> PutBuilder<T> {
        PutBuilder {
            client: self.inner.clone(),
            key: key.into(),
            value: value.into(),
            lease: 0,
            prev_kv: false,
        }
    }

    /// Get a key from the store.
    pub async fn get(&self, key: impl Into<Vec<u8>>) -> crate::Result<pb::GetResponse> {
        let resp = self
            .inner
            .clone()
            .get(Request::new(pb::GetRequest {
                key: key.into(),
                range_end: Vec::new(),
                limit: 0,
                revision: 0,
                serializable: false,
                sort_order: pb::SortOrder::None.into(),
                sort_target: pb::SortTarget::Key.into(),
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Create a [`GetBuilder`] for a Get request with optional parameters.
    pub fn get_builder(&self, key: impl Into<Vec<u8>>) -> GetBuilder<T> {
        GetBuilder {
            client: self.inner.clone(),
            key: key.into(),
            range_end: Vec::new(),
            limit: 0,
            revision: 0,
            serializable: false,
            sort_order: pb::SortOrder::None.into(),
            sort_target: pb::SortTarget::Key.into(),
        }
    }

    /// Delete a key from the store.
    pub async fn delete(&self, key: impl Into<Vec<u8>>) -> crate::Result<pb::DeleteResponse> {
        let resp = self
            .inner
            .clone()
            .delete(Request::new(pb::DeleteRequest {
                key: key.into(),
                range_end: Vec::new(),
                prev_kv: false,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Create a [`DeleteBuilder`] for a Delete request with optional parameters.
    pub fn delete_builder(&self, key: impl Into<Vec<u8>>) -> DeleteBuilder<T> {
        DeleteBuilder {
            client: self.inner.clone(),
            key: key.into(),
            range_end: Vec::new(),
            prev_kv: false,
        }
    }

    /// Range scan keys in [key, range_end).
    pub async fn range(
        &self,
        key: impl Into<Vec<u8>>,
        range_end: impl Into<Vec<u8>>,
    ) -> crate::Result<pb::RangeResponse> {
        let resp = self
            .inner
            .clone()
            .range(Request::new(pb::RangeRequest {
                key: key.into(),
                range_end: range_end.into(),
                limit: 0,
                revision: 0,
                sort_order: pb::SortOrder::None.into(),
                sort_target: pb::SortTarget::Key.into(),
                serializable: false,
            }))
            .await?;
        Ok(resp.into_inner())
    }

    /// Create a [`RangeBuilder`] for a Range request with optional parameters.
    pub fn range_builder(
        &self,
        key: impl Into<Vec<u8>>,
        range_end: impl Into<Vec<u8>>,
    ) -> RangeBuilder<T> {
        RangeBuilder {
            client: self.inner.clone(),
            key: key.into(),
            range_end: range_end.into(),
            limit: 0,
            revision: 0,
            sort_order: pb::SortOrder::None.into(),
            sort_target: pb::SortTarget::Key.into(),
            serializable: false,
        }
    }

    /// Execute a transaction.
    pub async fn txn(&self, request: pb::TxnRequest) -> crate::Result<pb::TxnResponse> {
        let resp = self.inner.clone().txn(Request::new(request)).await?;
        Ok(resp.into_inner())
    }
}

/// Builder for Put requests.
pub struct PutBuilder<T = tonic::transport::Channel> {
    client: pb::aether_kv_client::AetherKvClient<T>,
    key: Vec<u8>,
    value: Vec<u8>,
    lease: i64,
    prev_kv: bool,
}

impl<T> PutBuilder<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub fn lease(mut self, lease_id: i64) -> Self {
        self.lease = lease_id;
        self
    }

    pub fn prev_kv(mut self) -> Self {
        self.prev_kv = true;
        self
    }

    pub async fn send(mut self) -> crate::Result<pb::PutResponse> {
        let resp = self
            .client
            .put(Request::new(pb::PutRequest {
                key: self.key,
                value: self.value,
                lease: self.lease,
                prev_kv: self.prev_kv,
            }))
            .await?;
        Ok(resp.into_inner())
    }
}

/// Builder for Get requests.
pub struct GetBuilder<T = tonic::transport::Channel> {
    client: pb::aether_kv_client::AetherKvClient<T>,
    key: Vec<u8>,
    range_end: Vec<u8>,
    limit: i64,
    revision: i64,
    serializable: bool,
    sort_order: i32,
    sort_target: i32,
}

impl<T> GetBuilder<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub fn range_end(mut self, range_end: impl Into<Vec<u8>>) -> Self {
        self.range_end = range_end.into();
        self
    }

    pub fn limit(mut self, limit: i64) -> Self {
        self.limit = limit;
        self
    }

    pub fn revision(mut self, revision: i64) -> Self {
        self.revision = revision;
        self
    }

    pub fn serializable(mut self) -> Self {
        self.serializable = true;
        self
    }

    pub fn sort(mut self, order: pb::SortOrder, target: pb::SortTarget) -> Self {
        self.sort_order = order.into();
        self.sort_target = target.into();
        self
    }

    pub async fn send(mut self) -> crate::Result<pb::GetResponse> {
        let resp = self
            .client
            .get(Request::new(pb::GetRequest {
                key: self.key,
                range_end: self.range_end,
                limit: self.limit,
                revision: self.revision,
                serializable: self.serializable,
                sort_order: self.sort_order,
                sort_target: self.sort_target,
            }))
            .await?;
        Ok(resp.into_inner())
    }
}

/// Builder for Delete requests.
pub struct DeleteBuilder<T = tonic::transport::Channel> {
    client: pb::aether_kv_client::AetherKvClient<T>,
    key: Vec<u8>,
    range_end: Vec<u8>,
    prev_kv: bool,
}

impl<T> DeleteBuilder<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub fn range_end(mut self, range_end: impl Into<Vec<u8>>) -> Self {
        self.range_end = range_end.into();
        self
    }

    pub fn prev_kv(mut self) -> Self {
        self.prev_kv = true;
        self
    }

    pub async fn send(mut self) -> crate::Result<pb::DeleteResponse> {
        let resp = self
            .client
            .delete(Request::new(pb::DeleteRequest {
                key: self.key,
                range_end: self.range_end,
                prev_kv: self.prev_kv,
            }))
            .await?;
        Ok(resp.into_inner())
    }
}

/// Builder for Range requests.
pub struct RangeBuilder<T = tonic::transport::Channel> {
    client: pb::aether_kv_client::AetherKvClient<T>,
    key: Vec<u8>,
    range_end: Vec<u8>,
    limit: i64,
    revision: i64,
    sort_order: i32,
    sort_target: i32,
    serializable: bool,
}

impl<T> RangeBuilder<T>
where
    T: tonic::client::GrpcService<tonic::body::Body> + Clone,
    T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    pub fn limit(mut self, limit: i64) -> Self {
        self.limit = limit;
        self
    }

    pub fn revision(mut self, revision: i64) -> Self {
        self.revision = revision;
        self
    }

    pub fn sort(mut self, order: pb::SortOrder, target: pb::SortTarget) -> Self {
        self.sort_order = order.into();
        self.sort_target = target.into();
        self
    }

    pub fn serializable(mut self) -> Self {
        self.serializable = true;
        self
    }

    pub async fn send(mut self) -> crate::Result<pb::RangeResponse> {
        let resp = self
            .client
            .range(Request::new(pb::RangeRequest {
                key: self.key,
                range_end: self.range_end,
                limit: self.limit,
                revision: self.revision,
                sort_order: self.sort_order,
                sort_target: self.sort_target,
                serializable: self.serializable,
            }))
            .await?;
        Ok(resp.into_inner())
    }
}
