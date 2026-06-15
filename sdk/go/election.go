package aether

import (
	"context"
	"io"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// ElectionClient provides distributed leader election operations.
type ElectionClient struct {
	conn pb.AetherElectionClient
}

// Campaign waits to acquire leadership for the given election name.
// Returns a leader key that can be used to resign or query leadership.
func (c *ElectionClient) Campaign(ctx context.Context, name []byte, leaseID int64, value []byte) (*pb.CampaignResponse, error) {
	return c.conn.Campaign(ctx, &pb.CampaignRequest{
		Name:    name,
		LeaseId: leaseID,
		Value:   value,
	})
}

// Leader returns the current leader of the given election.
func (c *ElectionClient) Leader(ctx context.Context, name []byte) (*pb.LeaderResponse, error) {
	return c.conn.Leader(ctx, &pb.LeaderRequest{Name: name})
}

// Resign voluntarily gives up leadership for the given leader key.
func (c *ElectionClient) Resign(ctx context.Context, leaderKey []byte) (*pb.ResignResponse, error) {
	return c.conn.Resign(ctx, &pb.ResignRequest{LeaderKey: leaderKey})
}

// Observe streams leadership changes for the given election name.
func (c *ElectionClient) Observe(ctx context.Context, name []byte) (<-chan ObserveResult, error) {
	stream, err := c.conn.Observe(ctx, &pb.ObserveRequest{Name: name})
	if err != nil {
		return nil, err
	}

	ch := make(chan ObserveResult, 16)
	go func() {
		defer close(ch)
		for {
			resp, err := stream.Recv()
			if err != nil {
				if err == io.EOF {
					return
				}
				select {
				case ch <- ObserveResult{Err: err}:
				case <-ctx.Done():
					return
				}
				return
			}
			select {
			case ch <- ObserveResult{Response: resp}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

// ObserveResult wraps an observe response or error.
type ObserveResult struct {
	Response *pb.ObserveResponse
	Err      error
}
