package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// LockClient provides distributed lock operations.
type LockClient struct {
	conn pb.AetherLockClient
}

// Lock acquires a distributed lock with the given name.
// The lock is associated with the provided leaseID and will be
// automatically released when the lease expires.
func (c *LockClient) Lock(ctx context.Context, name []byte, leaseID int64) (*pb.LockResponse, error) {
	return c.conn.Lock(ctx, &pb.LockRequest{Name: name, LeaseId: leaseID})
}

// Unlock releases a distributed lock.
func (c *LockClient) Unlock(ctx context.Context, key []byte) (*pb.UnlockResponse, error) {
	return c.conn.Unlock(ctx, &pb.UnlockRequest{Key: key})
}

// Query returns information about a lock.
func (c *LockClient) Query(ctx context.Context, name []byte) (*pb.LockQueryResponse, error) {
	return c.conn.LockQuery(ctx, &pb.LockQueryRequest{Name: name})
}
