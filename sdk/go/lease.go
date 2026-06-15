package aether

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// LeaseClient provides lease management operations.
type LeaseClient struct {
	conn pb.AetherLeaseClient
}

// Grant creates a new lease with the given TTL.
func (c *LeaseClient) Grant(ctx context.Context, ttl int64) (*pb.LeaseGrantResponse, error) {
	return c.conn.LeaseGrant(ctx, &pb.LeaseGrantRequest{Ttl: ttl})
}

// Revoke revokes a lease and deletes all attached keys.
func (c *LeaseClient) Revoke(ctx context.Context, id int64) (*pb.LeaseRevokeResponse, error) {
	return c.conn.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{Id: id})
}

// TimeToLive returns the remaining TTL of a lease.
func (c *LeaseClient) TimeToLive(ctx context.Context, id int64, keys bool) (*pb.LeaseTimeToLiveResponse, error) {
	return c.conn.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{Id: id, Keys: keys})
}

// Leases lists all active leases.
func (c *LeaseClient) Leases(ctx context.Context) (*pb.LeaseLeasesResponse, error) {
	return c.conn.LeaseLeases(ctx, &pb.LeaseLeasesRequest{})
}

// KeepAlive starts a keep-alive stream for the given lease.
func (c *LeaseClient) KeepAlive(ctx context.Context, id int64) (*LeaseKeepAlive, error) {
	stream, err := c.conn.LeaseKeepAlive(ctx)
	if err != nil {
		return nil, err
	}
	return &LeaseKeepAlive{stream: stream, id: id}, nil
}

// LeaseKeepAlive manages a lease keep-alive stream.
type LeaseKeepAlive struct {
	stream pb.AetherLease_LeaseKeepAliveClient
	id     int64
}

// Send sends a keep-alive request for the lease.
func (k *LeaseKeepAlive) Send() error {
	return k.stream.Send(&pb.LeaseKeepAliveRequest{Id: k.id})
}

// Recv receives the keep-alive response.
func (k *LeaseKeepAlive) Recv() (*pb.LeaseKeepAliveResponse, error) {
	return k.stream.Recv()
}

// StartKeepAlive starts a background goroutine that sends keep-alive requests
// at the given interval. Returns a stop function that cancels the goroutine.
// If onError is non-nil, it is called when the keep-alive stream encounters an
// error (e.g. connection drop). The goroutine exits after calling onError.
func (c *LeaseClient) StartKeepAlive(ctx context.Context, id int64, interval time.Duration, onError func(error)) (stop func(), err error) {
	if interval <= 0 {
		return nil, errors.New("aether: keepalive interval must be positive")
	}
	ctx, cancel := context.WithCancel(ctx)
	ka, err := c.KeepAlive(ctx, id)
	if err != nil {
		cancel()
		return nil, err
	}

	var once sync.Once
	var stopped atomic.Bool
	reportError := func(err error) {
		once.Do(func() {
			if onError != nil {
				onError(err)
			}
		})
	}

	go func() {
		defer cancel()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := ka.Send(); err != nil {
					if !stopped.Load() {
						reportError(err)
					}
					return
				}
			}
		}
	}()

	go func() {
		for {
			if _, err := ka.Recv(); err != nil {
				if !stopped.Load() {
					reportError(err)
				}
				cancel()
				return
			}
		}
	}()

	return func() {
		stopped.Store(true)
		cancel()
	}, nil
}
