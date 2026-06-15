package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// QueueClient provides distributed FIFO queue operations.
type QueueClient struct {
	conn pb.AetherQueueClient
}

// Enqueue adds an item to the named queue.
func (c *QueueClient) Enqueue(ctx context.Context, name, value []byte) (*pb.QueueEnqueueResponse, error) {
	return c.conn.Enqueue(ctx, &pb.QueueEnqueueRequest{Name: name, Value: value})
}

// Dequeue removes and returns the front item from the named queue.
func (c *QueueClient) Dequeue(ctx context.Context, name []byte) (*pb.QueueDequeueResponse, error) {
	return c.conn.Dequeue(ctx, &pb.QueueDequeueRequest{Name: name})
}

// Peek returns the front item without removing it.
func (c *QueueClient) Peek(ctx context.Context, name []byte) (*pb.QueuePeekResponse, error) {
	return c.conn.Peek(ctx, &pb.QueuePeekRequest{Name: name})
}
