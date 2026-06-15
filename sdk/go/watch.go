package aether

import (
	"context"
	"io"
	"sync"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// WatchClient provides watch operations for key change notifications.
type WatchClient struct {
	conn pb.AetherWatchClient
}

// Watch creates a bidirectional watch stream.
func (c *WatchClient) Watch(ctx context.Context) (*WatchStream, error) {
	stream, err := c.conn.Watch(ctx)
	if err != nil {
		return nil, err
	}
	return &WatchStream{stream: stream, ctx: ctx}, nil
}

// WatchStream is a bidirectional watch stream.
type WatchStream struct {
	stream   pb.AetherWatch_WatchClient
	ctx      context.Context
	recvOnce sync.Once
	recvCh   <-chan WatchResult
}

// Create sends a watch create request for a key or key range.
func (s *WatchStream) Create(req *pb.WatchCreateRequest) error {
	return s.stream.Send(&pb.WatchRequest{
		Request: &pb.WatchRequest_Create{Create: req},
	})
}

// Cancel sends a watch cancel request.
func (s *WatchStream) Cancel(watchID int64) error {
	return s.stream.Send(&pb.WatchRequest{
		Request: &pb.WatchRequest_Cancel{Cancel: &pb.WatchCancelRequest{WatchId: watchID}},
	})
}

// Recv receives the next watch response from the stream.
func (s *WatchStream) Recv() (*pb.WatchResponse, error) {
	return s.stream.Recv()
}

// RecvChan returns a channel that yields watch responses.
// The channel is closed when the stream ends or an error occurs.
// Cancel the context passed to Watch() to stop the stream and close the channel.
// Safe to call multiple times — only the first call spawns the goroutine.
func (s *WatchStream) RecvChan() <-chan WatchResult {
	s.recvOnce.Do(func() {
		ch := make(chan WatchResult, 16)
		s.recvCh = ch
		go func() {
			defer close(ch)
			for {
				resp, err := s.stream.Recv()
				if err != nil {
					if err != io.EOF {
						select {
						case ch <- WatchResult{Err: err}:
						case <-s.ctx.Done():
						}
					}
					return
				}
				select {
				case ch <- WatchResult{Response: resp}:
				case <-s.ctx.Done():
					return
				}
			}
		}()
	})
	return s.recvCh
}

// WatchResult wraps a watch response or error.
type WatchResult struct {
	Response *pb.WatchResponse
	Err      error
}
