// Package aether provides a Go client SDK for the Aether distributed key-value store.
package aether

import (
	"crypto/tls"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// Client is the entry point for interacting with an Aether cluster.
type Client struct {
	conn *grpc.ClientConn

	KV          *KVClient
	Watch       *WatchClient
	Lease       *LeaseClient
	Auth        *AuthClient
	Cluster     *ClusterClient
	Maintenance *MaintenanceClient
	Lock        *LockClient
	Election    *ElectionClient
	Session     *SessionClient
	Shard       *ShardClient
	Barrier     *BarrierClient
	Queue       *QueueClient
}

// Config holds configuration for creating a Client.
type Config struct {
	// Endpoints is a list of Aether server addresses (host:port).
	Endpoints []string
	// DialTimeout is the timeout for establishing a connection. Default: 5s.
	DialTimeout time.Duration
	// TLS configures TLS for the connection. If nil, plaintext is used.
	TLS *tls.Config
	// DialOptions are additional gRPC dial options.
	DialOptions []grpc.DialOption
}

func (c *Config) defaults() {
	if c.DialTimeout == 0 {
		c.DialTimeout = 5 * time.Second
	}
}

// NewClient creates a new Aether client connected to the first available endpoint.
func NewClient(cfg Config) (*Client, error) {
	cfg.defaults()

	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("aether: at least one endpoint is required")
	}

	opts := cfg.DialOptions
	if cfg.TLS != nil {
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(cfg.TLS)))
	} else {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	if cfg.DialTimeout > 0 {
		opts = append(opts, grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.DefaultConfig,
			MinConnectTimeout: cfg.DialTimeout,
		}))
	}

	// TODO: implement endpoint load balancing / failover.
	// Currently only the first endpoint is used.
	conn, err := grpc.NewClient(cfg.Endpoints[0], opts...)
	if err != nil {
		return nil, err
	}

	return newClientFromConn(conn), nil
}

func newClientFromConn(conn *grpc.ClientConn) *Client {
	return &Client{
		conn:        conn,
		KV:          &KVClient{conn: pb.NewAetherKVClient(conn)},
		Watch:       &WatchClient{conn: pb.NewAetherWatchClient(conn)},
		Lease:       &LeaseClient{conn: pb.NewAetherLeaseClient(conn)},
		Auth:        &AuthClient{conn: pb.NewAetherAuthClient(conn)},
		Cluster:     &ClusterClient{conn: pb.NewAetherClusterClient(conn)},
		Maintenance: &MaintenanceClient{conn: pb.NewAetherMaintenanceClient(conn)},
		Lock:        &LockClient{conn: pb.NewAetherLockClient(conn)},
		Election:    &ElectionClient{conn: pb.NewAetherElectionClient(conn)},
		Session:     &SessionClient{conn: pb.NewAetherSessionClient(conn)},
		Shard:       &ShardClient{conn: pb.NewAetherShardClient(conn)},
		Barrier:     &BarrierClient{conn: pb.NewAetherBarrierClient(conn)},
		Queue:       &QueueClient{conn: pb.NewAetherQueueClient(conn)},
	}
}

// Close closes the underlying gRPC connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Conn returns the underlying gRPC connection for advanced use cases.
func (c *Client) Conn() *grpc.ClientConn {
	return c.conn
}

// NewClientFromConn creates a Client from an existing gRPC connection.
func NewClientFromConn(conn *grpc.ClientConn) *Client {
	return newClientFromConn(conn)
}
