package aether

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// SessionClient provides session management operations.
type SessionClient struct {
	conn pb.AetherSessionClient
}

// Create creates a new session with the requested TTL.
func (c *SessionClient) Create(ctx context.Context, ttl int64) (*pb.SessionCreateResponse, error) {
	return c.conn.Create(ctx, &pb.SessionCreateRequest{Ttl: ttl})
}

// Close closes a session and deletes all attached keys.
func (c *SessionClient) Close(ctx context.Context, id int64) (*pb.SessionCloseResponse, error) {
	return c.conn.Close(ctx, &pb.SessionCloseRequest{Id: id})
}

// Query returns information about a session.
func (c *SessionClient) Query(ctx context.Context, id int64) (*pb.SessionQueryResponse, error) {
	return c.conn.Query(ctx, &pb.SessionQueryRequest{Id: id})
}

// KeepAlive starts a keep-alive stream for the given session.
func (c *SessionClient) KeepAlive(ctx context.Context, id int64) (*SessionKeepAlive, error) {
	stream, err := c.conn.KeepAlive(ctx)
	if err != nil {
		return nil, err
	}
	return &SessionKeepAlive{stream: stream, id: id}, nil
}

// SessionKeepAlive manages a session keep-alive stream.
type SessionKeepAlive struct {
	stream pb.AetherSession_KeepAliveClient
	id     int64
}

// Send sends a keep-alive request for the session.
func (k *SessionKeepAlive) Send() error {
	return k.stream.Send(&pb.SessionKeepAliveRequest{Id: k.id})
}

// Recv receives the keep-alive response.
func (k *SessionKeepAlive) Recv() (*pb.SessionKeepAliveResponse, error) {
	return k.stream.Recv()
}

// StartKeepAlive starts a background goroutine that sends keep-alive requests
// at the given interval. Returns a stop function that cancels the goroutine.
// If onError is non-nil, it is called when the keep-alive stream encounters an
// error (e.g. connection drop). The goroutine exits after calling onError.
func (c *SessionClient) StartKeepAlive(ctx context.Context, id int64, interval time.Duration, onError func(error)) (stop func(), err error) {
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
