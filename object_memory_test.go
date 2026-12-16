package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"testing"
)

func TestMemoryObjectStoreRangeOverflow(t *testing.T) {
	store := NewMemoryObjectStore()
	data := []byte("object-data")
	digest := sha256.Sum256(data)
	if err := store.Put(context.Background(), "object", bytes.NewReader(data), int64(len(data)), hex.EncodeToString(digest[:])); err != nil {
		t.Fatal(err)
	}
	reader, err := store.Get(context.Background(), "object", 1, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(actual, data[1:]) {
		t.Fatalf("overflow range = %q, %v", actual, err)
	}
}
