package aether

import (
	"context"

	pb "github.com/aether-io/aether/sdk/go/aetherpb"
)

// KVClient provides key-value operations.
type KVClient struct {
	conn pb.AetherKVClient
}

// Put puts a key-value pair into the store.
func (c *KVClient) Put(ctx context.Context, key, value []byte, opts ...PutOption) (*pb.PutResponse, error) {
	req := &pb.PutRequest{Key: key, Value: value}
	for _, opt := range opts {
		opt(req)
	}
	return c.conn.Put(ctx, req)
}

// Get retrieves a key or range of keys from the store.
func (c *KVClient) Get(ctx context.Context, key []byte, opts ...GetOption) (*pb.GetResponse, error) {
	req := &pb.GetRequest{Key: key}
	for _, opt := range opts {
		opt(req)
	}
	return c.conn.Get(ctx, req)
}

// Delete deletes a key or range of keys from the store.
func (c *KVClient) Delete(ctx context.Context, key []byte, opts ...DeleteOption) (*pb.DeleteResponse, error) {
	req := &pb.DeleteRequest{Key: key}
	for _, opt := range opts {
		opt(req)
	}
	return c.conn.Delete(ctx, req)
}

// Range retrieves keys in the range [key, range_end).
func (c *KVClient) Range(ctx context.Context, key, rangeEnd []byte, opts ...RangeOption) (*pb.RangeResponse, error) {
	req := &pb.RangeRequest{Key: key, RangeEnd: rangeEnd}
	for _, opt := range opts {
		opt(req)
	}
	return c.conn.Range(ctx, req)
}

// Txn processes multiple operations in a single transaction.
func (c *KVClient) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	return c.conn.Txn(ctx, req)
}

// --- Put options ---

// PutOption configures a Put request.
type PutOption func(*pb.PutRequest)

// WithLease attaches a lease to the key.
func WithLease(leaseID int64) PutOption {
	return func(r *pb.PutRequest) { r.Lease = leaseID }
}

// WithPrevKV requests the previous key-value pair in the response.
func WithPrevKV() PutOption {
	return func(r *pb.PutRequest) { r.PrevKv = true }
}

// --- Get options ---

// GetOption configures a Get request.
type GetOption func(*pb.GetRequest)

// WithRangeEnd sets the upper bound of the range.
func WithRangeEnd(rangeEnd []byte) GetOption {
	return func(r *pb.GetRequest) { r.RangeEnd = rangeEnd }
}

// WithLimit sets the maximum number of keys to return.
func WithLimit(limit int64) GetOption {
	return func(r *pb.GetRequest) { r.Limit = limit }
}

// WithRevision reads at a specific point-in-time revision.
func WithRevision(rev int64) GetOption {
	return func(r *pb.GetRequest) { r.Revision = rev }
}

// WithSerializable enables serializable reads (may read stale data).
func WithSerializable() GetOption {
	return func(r *pb.GetRequest) { r.Serializable = true }
}

// WithSort sets the sort order and target for range results.
func WithSort(order pb.SortOrder, target pb.SortTarget) GetOption {
	return func(r *pb.GetRequest) {
		r.SortOrder = order
		r.SortTarget = target
	}
}

// --- Delete options ---

// DeleteOption configures a Delete request.
type DeleteOption func(*pb.DeleteRequest)

// DeleteWithRangeEnd sets the upper bound of the range to delete.
func DeleteWithRangeEnd(rangeEnd []byte) DeleteOption {
	return func(r *pb.DeleteRequest) { r.RangeEnd = rangeEnd }
}

// DeleteWithPrevKV requests the deleted key-value pairs in the response.
func DeleteWithPrevKV() DeleteOption {
	return func(r *pb.DeleteRequest) { r.PrevKv = true }
}

// --- Range options ---

// RangeOption configures a Range request.
type RangeOption func(*pb.RangeRequest)

// RangeWithLimit sets the maximum number of keys to return.
func RangeWithLimit(limit int64) RangeOption {
	return func(r *pb.RangeRequest) { r.Limit = limit }
}

// RangeWithRevision reads at a specific point-in-time revision.
func RangeWithRevision(rev int64) RangeOption {
	return func(r *pb.RangeRequest) { r.Revision = rev }
}

// RangeWithSort sets the sort order and target.
func RangeWithSort(order pb.SortOrder, target pb.SortTarget) RangeOption {
	return func(r *pb.RangeRequest) {
		r.SortOrder = order
		r.SortTarget = target
	}
}

// RangeWithSerializable enables serializable reads.
func RangeWithSerializable() RangeOption {
	return func(r *pb.RangeRequest) { r.Serializable = true }
}
