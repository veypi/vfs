package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"sync"
	"testing"
)

type recordingObjectStore struct {
	objects *MemoryObjectStore
	mu      sync.Mutex
	calls   int
	bytes   int64
}

func newRecordingObjectStore(data []byte) *recordingObjectStore {
	objects := NewMemoryObjectStore()
	digest := sha256.Sum256(data)
	if err := objects.Put(context.Background(), "object", bytes.NewReader(data), int64(len(data)), hex.EncodeToString(digest[:])); err != nil {
		panic(err)
	}
	return &recordingObjectStore{objects: objects}
}

func (s *recordingObjectStore) Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error {
	return s.objects.Put(ctx, key, body, size, sha256Hex)
}

func (s *recordingObjectStore) Delete(ctx context.Context, key string) error {
	return s.objects.Delete(ctx, key)
}

func (s *recordingObjectStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.calls++
	s.bytes += length
	s.mu.Unlock()
	return s.objects.Get(ctx, key, offset, length)
}

func (s *recordingObjectStore) counts() (int, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.bytes
}

func TestRemoteReadAtSequentialReadAhead(t *testing.T) {
	data := make([]byte, 2*remoteReadAhead)
	for i := range data {
		data[i] = byte(i * 17)
	}
	store := newRecordingObjectStore(data)
	file := &remoteReadFile{fs: &pgFS{objects: store}, key: "object", size: int64(len(data))}
	buffer := make([]byte, 4096)
	for i := 0; i < 16; i++ {
		offset := int64(i * len(buffer))
		n, err := file.ReadAt(buffer, offset)
		if err != nil || n != len(buffer) {
			t.Fatalf("ReadAt %d = %d, %v", i, n, err)
		}
		if !bytes.Equal(buffer, data[offset:offset+int64(len(buffer))]) {
			t.Fatalf("ReadAt %d returned wrong content", i)
		}
	}
	calls, bytesRead := store.counts()
	if calls != 2 {
		t.Fatalf("S3 calls = %d, want 2", calls)
	}
	if bytesRead != int64(len(buffer)+remoteReadAhead) {
		t.Fatalf("S3 bytes = %d, want %d", bytesRead, len(buffer)+remoteReadAhead)
	}
}

func TestRemoteReadAtRandomDoesNotReadAhead(t *testing.T) {
	data := make([]byte, 2*remoteReadAhead)
	store := newRecordingObjectStore(data)
	file := &remoteReadFile{fs: &pgFS{objects: store}, key: "object", size: int64(len(data))}
	offsets := []int64{remoteReadAhead, 4096, 384 * 1024, 128 * 1024, 508 * 1024}
	buffer := make([]byte, 4096)
	for _, offset := range offsets {
		if _, err := file.ReadAt(buffer, offset); err != nil {
			t.Fatal(err)
		}
	}
	calls, bytesRead := store.counts()
	if calls != len(offsets) {
		t.Fatalf("S3 calls = %d, want %d", calls, len(offsets))
	}
	if bytesRead != int64(len(offsets)*len(buffer)) {
		t.Fatalf("S3 bytes = %d, want %d", bytesRead, len(offsets)*len(buffer))
	}
}
