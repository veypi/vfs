package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
	"testing"
)

func testS3ConfigFromEnv() (S3Config, bool) {
	endpoint := os.Getenv("VFS_TEST_S3_ENDPOINT")
	if endpoint == "" {
		return S3Config{}, false
	}
	secure, _ := strconv.ParseBool(os.Getenv("VFS_TEST_S3_SECURE"))
	bucket := os.Getenv("VFS_TEST_S3_BUCKET")
	if bucket == "" {
		bucket = "vfs-benchmark"
	}
	return S3Config{
		Endpoint:  endpoint,
		AccessKey: os.Getenv("VFS_TEST_S3_ACCESS_KEY"),
		SecretKey: os.Getenv("VFS_TEST_S3_SECRET_KEY"),
		Bucket:    bucket,
		Prefix:    "test",
		Secure:    secure,
	}, true
}

func TestS3ObjectStore(t *testing.T) {
	cfg, ok := testS3ConfigFromEnv()
	if !ok {
		t.Skip("VFS_TEST_S3_ENDPOINT is not set")
	}
	store, err := NewS3ObjectStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := "contract/object"
	data := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	digest := sha256.Sum256(data)
	expected := hex.EncodeToString(digest[:])
	if err := store.Put(ctx, key, bytes.NewReader(data), int64(len(data)), expected); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Delete(context.Background(), key) })
	reader, err := store.Get(ctx, key, 8, 16)
	if err != nil {
		t.Fatal(err)
	}
	rangeData, err := io.ReadAll(reader)
	if closeErr := reader.Close(); err == nil {
		err = closeErr
	}
	if err != nil || !bytes.Equal(rangeData, data[8:24]) {
		t.Fatalf("range read = %q, %v", rangeData, err)
	}
	overflow, err := store.Get(ctx, key, 1, math.MaxInt64)
	if err != nil {
		t.Fatal(err)
	}
	overflowData, err := io.ReadAll(overflow)
	_ = overflow.Close()
	if err != nil || !bytes.Equal(overflowData, data[1:]) {
		t.Fatalf("overflow range read length = %d, %v", len(overflowData), err)
	}
	empty, err := store.Get(ctx, key, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	emptyData, err := io.ReadAll(empty)
	if err != nil || len(emptyData) != 0 {
		t.Fatalf("empty range = %q, %v", emptyData, err)
	}
	_ = empty.Close()
	wrongDigest := sha256.Sum256([]byte("wrong"))
	if err := store.Put(ctx, key, bytes.NewReader(data), int64(len(data)), hex.EncodeToString(wrongDigest[:])); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong SHA error = %v", err)
	}
	reader, err = store.Get(ctx, key, 0, -1)
	if err == nil {
		_, err = io.ReadAll(reader)
		_ = reader.Close()
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted checksum mismatch object read error = %v", err)
	}
	if err := store.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, key); err != nil {
		t.Fatalf("second delete = %v", err)
	}
}
