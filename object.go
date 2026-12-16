package vfs

import (
	"context"
	"io"
)

// ObjectStore stores immutable byte sequences. Implementations must make Put
// durable before returning and treat Delete of a missing object as success.
// Get with length < 0 reads to the end of the object.
type ObjectStore interface {
	Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error
	Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
}
