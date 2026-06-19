pub mod auth;
pub mod barrier;
pub mod cluster;
pub mod election;
pub mod keep_alive;
pub mod kv;
pub mod lease;
pub mod lock;
pub mod maintenance;
pub mod queue;
pub mod session;
pub mod shard;
pub mod watch;

pub mod pb {
    tonic::include_proto!("aether");
}

use std::time::Duration;
use tonic::codegen::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig};

/// Error type for the Aether client SDK.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::Status),

    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    #[error("invalid endpoint: {0}")]
    InvalidEndpoint(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("at least one endpoint is required")]
    NoEndpoints,

    #[error("connection timed out")]
    ConnectTimeout,
}

pub type Result<T> = std::result::Result<T, Error>;

/// Configuration for creating a [`Client`].
pub struct Config {
    /// Aether server endpoints (host:port).
    ///
    /// Currently only the first endpoint is used.
    // TODO: implement endpoint load balancing / failover.
    pub endpoints: Vec<String>,
    /// TLS configuration. If `None`, plaintext is used.
    pub tls: Option<ClientTlsConfig>,
    /// Timeout for establishing the gRPC connection. Default: 5s.
    pub dial_timeout: Duration,
    /// Optional authentication token sent as `authorization` metadata.
    pub token: Option<String>,
}

impl Config {
    pub fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints,
            tls: None,
            dial_timeout: Duration::from_secs(5),
            token: None,
        }
    }

    pub fn with_tls(mut self, tls: ClientTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn with_dial_timeout(mut self, timeout: Duration) -> Self {
        self.dial_timeout = timeout;
        self
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }
}

/// gRPC interceptor that attaches an authentication token to every request.
#[derive(Clone)]
pub struct AuthInterceptor {
    token: String,
}

impl tonic::service::Interceptor for AuthInterceptor {
    fn call(
        &mut self,
        mut req: tonic::Request<()>,
    ) -> std::result::Result<tonic::Request<()>, tonic::Status> {
        req.metadata_mut().insert(
            "authorization",
            tonic::metadata::MetadataValue::try_from(format!("Bearer {}", self.token))
                .map_err(|_| tonic::Status::internal("invalid auth token"))?,
        );
        Ok(req)
    }
}

/// Entry point for interacting with an Aether cluster.
///
/// The type parameter `T` is the inner gRPC transport type.
/// Use [`Client::connect`] for an unauthenticated client, or
/// [`Client::connect_with_token`] for one that sends an auth token.
pub struct Client<T = Channel> {
    kv: kv::KvClient<T>,
    watch: watch::WatchClient<T>,
    lease: lease::LeaseClient<T>,
    auth: auth::AuthClient<T>,
    lock: lock::LockClient<T>,
    election: election::ElectionClient<T>,
    session: session::SessionClient<T>,
    cluster: cluster::ClusterClient<T>,
    maintenance: maintenance::MaintenanceClient<T>,
    barrier: barrier::BarrierClient<T>,
    queue: queue::QueueClient<T>,
    shard: shard::ShardClient<T>,
}

impl Client<Channel> {
    /// Connect without authentication.
    pub async fn connect(cfg: Config) -> Result<Self> {
        let channel = Self::build_channel(&cfg).await?;
        Ok(Self::from_channel(channel))
    }

    /// Create a client from an existing channel (no auth).
    pub fn from_channel(channel: Channel) -> Self {
        Self {
            kv: kv::KvClient::new(channel.clone()),
            watch: watch::WatchClient::new(channel.clone()),
            lease: lease::LeaseClient::new(channel.clone()),
            auth: auth::AuthClient::new(channel.clone()),
            lock: lock::LockClient::new(channel.clone()),
            election: election::ElectionClient::new(channel.clone()),
            session: session::SessionClient::new(channel.clone()),
            cluster: cluster::ClusterClient::new(channel.clone()),
            maintenance: maintenance::MaintenanceClient::new(channel.clone()),
            barrier: barrier::BarrierClient::new(channel.clone()),
            queue: queue::QueueClient::new(channel.clone()),
            shard: shard::ShardClient::new(channel),
        }
    }
}

impl Client<InterceptedService<Channel, AuthInterceptor>> {
    /// Connect with an authentication token.
    pub async fn connect_with_token(cfg: Config) -> Result<Self> {
        let token = cfg
            .token
            .clone()
            .ok_or(Error::InvalidArgument("token is required".to_string()))?;
        let channel = Self::build_channel(&cfg).await?;
        let interceptor = AuthInterceptor { token };
        Ok(Self::from_intercepted_channel(channel, interceptor))
    }

    /// Create a client from a channel and an auth interceptor.
    pub fn from_intercepted_channel(channel: Channel, interceptor: AuthInterceptor) -> Self {
        let svc = InterceptedService::new(channel, interceptor);
        Self {
            kv: kv::KvClient::new(svc.clone()),
            watch: watch::WatchClient::new(svc.clone()),
            lease: lease::LeaseClient::new(svc.clone()),
            auth: auth::AuthClient::new(svc.clone()),
            lock: lock::LockClient::new(svc.clone()),
            election: election::ElectionClient::new(svc.clone()),
            session: session::SessionClient::new(svc.clone()),
            cluster: cluster::ClusterClient::new(svc.clone()),
            maintenance: maintenance::MaintenanceClient::new(svc.clone()),
            barrier: barrier::BarrierClient::new(svc.clone()),
            queue: queue::QueueClient::new(svc.clone()),
            shard: shard::ShardClient::new(svc),
        }
    }
}

impl<T> Client<T> {
    pub fn kv(&self) -> &kv::KvClient<T> {
        &self.kv
    }

    pub fn watch(&self) -> &watch::WatchClient<T> {
        &self.watch
    }

    pub fn lease(&self) -> &lease::LeaseClient<T> {
        &self.lease
    }

    pub fn auth(&self) -> &auth::AuthClient<T> {
        &self.auth
    }

    pub fn lock(&self) -> &lock::LockClient<T> {
        &self.lock
    }

    pub fn election(&self) -> &election::ElectionClient<T> {
        &self.election
    }

    pub fn session(&self) -> &session::SessionClient<T> {
        &self.session
    }

    pub fn cluster(&self) -> &cluster::ClusterClient<T> {
        &self.cluster
    }

    pub fn maintenance(&self) -> &maintenance::MaintenanceClient<T> {
        &self.maintenance
    }

    pub fn barrier(&self) -> &barrier::BarrierClient<T> {
        &self.barrier
    }

    pub fn queue(&self) -> &queue::QueueClient<T> {
        &self.queue
    }

    pub fn shard(&self) -> &shard::ShardClient<T> {
        &self.shard
    }

    // Placed here (not in a Channel-specific impl) so both
    // `Client<Channel>` and `Client<InterceptedService<...>>` can call it.
    async fn build_channel(cfg: &Config) -> Result<Channel> {
        let endpoint = cfg.endpoints.first().ok_or(Error::NoEndpoints)?;
        let scheme = if cfg.tls.is_some() { "https" } else { "http" };
        let uri: tonic::transport::Uri = format!("{}://{}", scheme, endpoint)
            .parse()
            .map_err(|_| Error::InvalidEndpoint(format!("invalid endpoint: {}", endpoint)))?;

        let mut channel = Channel::builder(uri);
        if let Some(tls) = &cfg.tls {
            channel = channel.tls_config(tls.clone())?;
        }
        let channel = tokio::time::timeout(cfg.dial_timeout, channel.connect())
            .await
            .map_err(|_| Error::ConnectTimeout)??;

        Ok(channel)
    }
}
