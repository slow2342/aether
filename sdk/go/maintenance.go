package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// MaintenanceClient provides operational tools for cluster maintenance.
type MaintenanceClient struct {
	conn pb.AetherMaintenanceClient
}

func (c *MaintenanceClient) Defrag(ctx context.Context) (*pb.DefragResponse, error) {
	return c.conn.Defrag(ctx, &pb.DefragRequest{})
}

func (c *MaintenanceClient) Alarm(ctx context.Context, action pb.AlarmAction, alarmType pb.AlarmType, memberID uint64) (*pb.AlarmResponse, error) {
	return c.conn.Alarm(ctx, &pb.AlarmRequest{Action: action, Alarm: alarmType, MemberId: memberID})
}

func (c *MaintenanceClient) Status(ctx context.Context) (*pb.StatusResponse, error) {
	return c.conn.Status(ctx, &pb.StatusRequest{})
}
