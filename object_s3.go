package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"math"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config configures an S3-compatible ObjectStore. Endpoint is a host:port
// without a URL scheme. The bucket must already exist.
type S3Config struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	Prefix    string
	Secure    bool
}

// S3ObjectStore stores immutable objects through the S3 API.
type S3ObjectStore struct {
	client *minio.Client
	bucket string
	prefix string
}

func NewS3ObjectStore(cfg S3Config) (*S3ObjectStore, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, fmt.Errorf("vfs: S3 endpoint and bucket are required: %w", ErrInvalid)
	}
	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:           credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:          cfg.Secure,
		TrailingHeaders: true,
	})
	if err != nil {
		return nil, fmt.Errorf("vfs: create S3 client: %w", err)
	}
	return &S3ObjectStore{
		client: client,
		bucket: cfg.Bucket,
		prefix: strings.Trim(cfg.Prefix, "/"),
	}, nil
}

func (s *S3ObjectStore) objectKey(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + "/" + key
}

func (s *S3ObjectStore) Put(ctx context.Context, key string, body io.Reader, size int64, expectedSHA string) error {
	if size < 0 {
		return ErrInvalid
	}
	if _, err := hex.DecodeString(expectedSHA); err != nil || len(expectedSHA) != sha256.Size*2 {
		return ErrInvalid
	}
	reader := &s3HashReader{reader: body, hash: sha256.New()}
	_, err := s.client.PutObject(ctx, s.bucket, s.objectKey(key), reader, size, minio.PutObjectOptions{
		ContentType: "application/octet-stream",
		Checksum:    minio.ChecksumSHA256,
	})
	if err != nil {
		return fmt.Errorf("vfs: S3 put: %w", err)
	}
	if reader.size != size || hex.EncodeToString(reader.hash.Sum(nil)) != expectedSHA {
		_ = s.Delete(ctx, key)
		return ErrInvalid
	}
	return nil
}

func (s *S3ObjectStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length < -1 {
		return nil, ErrInvalid
	}
	if length == 0 {
		if _, err := s.client.StatObject(ctx, s.bucket, s.objectKey(key), minio.StatObjectOptions{}); err != nil {
			return nil, mapS3Error(err)
		}
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if length > 0 && offset > math.MaxInt64-length {
		length = -1
	}
	opts := minio.GetObjectOptions{}
	if length > 0 {
		opts.SetRange(offset, offset+length-1)
	} else if offset > 0 {
		opts.SetRange(offset, 0)
	}
	object, err := s.client.GetObject(ctx, s.bucket, s.objectKey(key), opts)
	if err != nil {
		return nil, mapS3Error(err)
	}
	return &s3ReadCloser{object: object}, nil
}

func (s *S3ObjectStore) Delete(ctx context.Context, key string) error {
	if err := s.client.RemoveObject(ctx, s.bucket, s.objectKey(key), minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("vfs: S3 delete: %w", err)
	}
	return nil
}

type s3HashReader struct {
	reader io.Reader
	hash   hash.Hash
	size   int64
}

func (r *s3HashReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
		r.size += int64(n)
	}
	return n, err
}

type s3ReadCloser struct {
	object *minio.Object
}

func (r *s3ReadCloser) Read(p []byte) (int, error) {
	n, err := r.object.Read(p)
	return n, mapS3Error(err)
}

func (r *s3ReadCloser) Close() error {
	return r.object.Close()
}

func mapS3Error(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	response := minio.ToErrorResponse(err)
	if response.Code == "NoSuchKey" || response.Code == "NoSuchBucket" {
		return fmt.Errorf("vfs: S3 object: %w", fs.ErrNotExist)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return fmt.Errorf("vfs: S3 read: %w", err)
}
