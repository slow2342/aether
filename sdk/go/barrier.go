package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// BarrierClient provides distributed barrier operations.
type BarrierClient struct {
	conn pb.AetherBarrierClient
}

// Create creates and holds a barrier. Other callers trying to enter will block
// until this barrier is released or its lease expires.
func (c *BarrierClient) Create(ctx context.Context, name []byte, leaseID int64) (*pb.BarrierCreateResponse, error) {
	return c.conn.Create(ctx, &pb.BarrierCreateRequest{Name: name, LeaseId: leaseID})
}

// Release releases the barrier, unblocking all waiters.
func (c *BarrierClient) Release(ctx context.Context, name []byte) (*pb.BarrierReleaseResponse, error) {
	return c.conn.Release(ctx, &pb.BarrierReleaseRequest{Name: name})
}

// Query returns whether the barrier is currently held.
func (c *BarrierClient) Query(ctx context.Context, name []byte) (*pb.BarrierQueryResponse, error) {
	return c.conn.Query(ctx, &pb.BarrierQueryRequest{Name: name})
}
