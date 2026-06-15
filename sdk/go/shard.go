package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// ShardClient provides data sharding operations.
type ShardClient struct {
	conn pb.AetherShardClient
}

func (c *ShardClient) GetRegion(ctx context.Context, key []byte) (*pb.GetRegionResponse, error) {
	return c.conn.GetRegion(ctx, &pb.GetRegionRequest{Key: key})
}

func (c *ShardClient) ListRegions(ctx context.Context) (*pb.ListRegionsResponse, error) {
	return c.conn.ListRegions(ctx, &pb.ListRegionsRequest{})
}

func (c *ShardClient) SplitRegion(ctx context.Context, regionID uint64, splitKey []byte) (*pb.SplitRegionResponse, error) {
	return c.conn.SplitRegion(ctx, &pb.SplitRegionRequest{RegionId: regionID, SplitKey: splitKey})
}
