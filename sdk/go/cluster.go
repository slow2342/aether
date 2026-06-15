package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// ClusterClient provides cluster membership management operations.
type ClusterClient struct {
	conn pb.AetherClusterClient
}

func (c *ClusterClient) MemberList(ctx context.Context) (*pb.MemberListResponse, error) {
	return c.conn.MemberList(ctx, &pb.MemberListRequest{})
}

func (c *ClusterClient) MemberAdd(ctx context.Context, addr string, isLearner bool) (*pb.MemberAddResponse, error) {
	return c.conn.MemberAdd(ctx, &pb.MemberAddRequest{Addr: addr, IsLearner: isLearner})
}

func (c *ClusterClient) MemberRemove(ctx context.Context, id uint64) (*pb.MemberRemoveResponse, error) {
	return c.conn.MemberRemove(ctx, &pb.MemberRemoveRequest{Id: id})
}

func (c *ClusterClient) MemberPromote(ctx context.Context, id uint64) (*pb.MemberPromoteResponse, error) {
	return c.conn.MemberPromote(ctx, &pb.MemberPromoteRequest{Id: id})
}
