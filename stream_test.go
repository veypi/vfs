package vfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The streaming contract is backend independent: staged content is invisible
// until Close publishes it, Abort discards it without touching the published
// content, and a cancelled context never publishes.

func TestStreamAbortKeepsPreviousContent(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			handle, err := filesystem.CreateContext(context.Background(), "/file", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("partial")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after abort = %q, %v", data, err)
			}
		})
	}
}

func TestStreamAbortDoesNotCreateFile(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			handle, err := filesystem.CreateContext(context.Background(), "/absent", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("partial")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.Stat("/absent"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("stat after abort = %v, want ErrNotExist", err)
			}
		})
	}
}

func TestStreamAbortIsIdempotent(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			handle, err := filesystem.CreateContext(context.Background(), "/file", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("partial")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatalf("first abort = %v", err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatalf("second abort = %v", err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatalf("third abort = %v", err)
			}
			if err := handle.Close(); err != nil {
				t.Fatalf("close after abort = %v", err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after abort = %q, %v", data, err)
			}
		})
	}
}

func TestStreamClosePublishesStagedContent(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			handle, err := filesystem.CreateContext(context.Background(), "/staged", WriteOptions{Perm: 0o600})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("published")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Close(); err != nil {
				t.Fatal(err)
			}
			if err := handle.Close(); err != nil {
				t.Fatalf("second close = %v", err)
			}
			data, err := filesystem.ReadFile("/staged")
			if err != nil || string(data) != "published" {
				t.Fatalf("content after close = %q, %v", data, err)
			}
		})
	}
}

func TestStreamStagedContentIsInvisibleUntilClose(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			handle, err := filesystem.CreateContext(context.Background(), "/staged", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer handle.Abort()
			if _, err := handle.Write([]byte("hidden")); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.Stat("/staged"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("stat while staged = %v, want ErrNotExist", err)
			}
			if _, err := filesystem.ReadFile("/staged"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("read while staged = %v, want ErrNotExist", err)
			}
			if err := handle.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/staged")
			if err != nil || string(data) != "hidden" {
				t.Fatalf("content after close = %q, %v", data, err)
			}
		})
	}
}

func TestStreamCancelledContextRejectsHandles(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := filesystem.OpenContext(ctx, "/file"); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled open = %v", err)
			}
			if _, err := filesystem.CreateContext(ctx, "/file", WriteOptions{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled create = %v", err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after cancelled create = %q, %v", data, err)
			}
		})
	}
}

func TestStreamCancelledReadFails(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			handle, err := filesystem.OpenContext(ctx, "/file")
			if err != nil {
				t.Fatal(err)
			}
			cancel()
			buffer := make([]byte, 4)
			if _, err := handle.Read(buffer); !errors.Is(err, context.Canceled) {
				t.Fatalf("read after cancel = %v", err)
			}
			if _, err := handle.ReadAt(buffer, 0); !errors.Is(err, context.Canceled) {
				t.Fatalf("read at after cancel = %v", err)
			}
			if err := handle.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStreamCancelledContextPreventsPublication(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			handle, err := filesystem.CreateContext(ctx, "/file", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("replacement")); err != nil {
				t.Fatal(err)
			}
			cancel()
			if err := handle.Close(); !errors.Is(err, context.Canceled) {
				t.Fatalf("close after cancel = %v", err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after cancelled close = %q, %v", data, err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatalf("abort after cancelled close = %v", err)
			}
		})
	}
}

func TestStreamFailedWriteDoesNotPublish(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			handle, err := filesystem.CreateContext(ctx, "/file", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			cancel()
			if _, err := handle.Write([]byte("replacement")); !errors.Is(err, context.Canceled) {
				t.Fatalf("write after cancel = %v", err)
			}
			if err := handle.Close(); !errors.Is(err, context.Canceled) {
				t.Fatalf("close after failed write = %v", err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after failed write = %q, %v", data, err)
			}
		})
	}
}

func TestStreamConditionalConflictDoesNotPublish(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			hash, err := fileSHA256ForTest([]byte("original"))
			if err != nil {
				t.Fatal(err)
			}
			stale := "sha256:" + strings.Repeat("0", 64)
			if err := filesystem.WriteFileIfHash("/file", stale, []byte("bad"), 0o600); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale whole-file write = %v", err)
			}
			data, err := filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after stale write = %q, %v", data, err)
			}
			handle, err := filesystem.CreateContext(context.Background(), "/file", WriteOptions{ExpectedHash: stale})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("bad")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Close(); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale staged write = %v", err)
			}
			data, err = filesystem.ReadFile("/file")
			if err != nil || string(data) != "original" {
				t.Fatalf("content after stale staged write = %q, %v", data, err)
			}
			matching, err := filesystem.CreateContext(context.Background(), "/file", WriteOptions{ExpectedHash: hash})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := matching.Write([]byte("replacement")); err != nil {
				t.Fatal(err)
			}
			if err := matching.Close(); err != nil {
				t.Fatalf("matching staged write = %v", err)
			}
			data, err = filesystem.ReadFile("/file")
			if err != nil || string(data) != "replacement" {
				t.Fatalf("content after matching staged write = %q, %v", data, err)
			}
		})
	}
}

func TestStreamExclusiveAbortReleasesName(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			handle, err := filesystem.CreateContext(context.Background(), "/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("staged")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatalf("second abort = %v", err)
			}
			if _, err := filesystem.Stat("/lock"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("stat after exclusive abort = %v, want ErrNotExist", err)
			}
			replacement, err := filesystem.CreateContext(context.Background(), "/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if err != nil {
				t.Fatalf("exclusive create after abort = %v", err)
			}
			if _, err := replacement.Write([]byte("final")); err != nil {
				t.Fatal(err)
			}
			if err := replacement.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/lock")
			if err != nil || string(data) != "final" {
				t.Fatalf("content after exclusive close = %q, %v", data, err)
			}
		})
	}
}

func TestStreamExclusiveConflictIsRejected(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/lock", []byte("existing"), 0o600); err != nil {
				t.Fatal(err)
			}
			handle, err := filesystem.CreateContext(context.Background(), "/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if !errors.Is(err, ErrExist) {
				if handle != nil {
					handle.Abort()
				}
				t.Fatalf("exclusive create over existing file = %v", err)
			}
			data, err := filesystem.ReadFile("/lock")
			if err != nil || string(data) != "existing" {
				t.Fatalf("content after rejected exclusive create = %q, %v", data, err)
			}
		})
	}
}

func TestStreamAbortReleasesPathForNextWriter(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			handle, err := filesystem.CreateContext(context.Background(), "/reuse", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("staged")); err != nil {
				t.Fatal(err)
			}
			if err := handle.Abort(); err != nil {
				t.Fatal(err)
			}
			second, err := filesystem.CreateContext(context.Background(), "/reuse", WriteOptions{})
			if err != nil {
				t.Fatalf("create after abort = %v", err)
			}
			if _, err := second.Write([]byte("final")); err != nil {
				t.Fatal(err)
			}
			if err := second.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/reuse")
			if err != nil || string(data) != "final" {
				t.Fatalf("content after reuse = %q, %v", data, err)
			}
		})
	}
}

func TestLocalStreamAbortLeavesNoStagingFile(t *testing.T) {
	root := t.TempDir()
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	handle, err := filesystem.CreateContext(context.Background(), "/staged", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	if err := handle.Abort(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".vfs-write-") {
			t.Fatalf("staging file survived abort: %s", filepath.Join(root, entry.Name()))
		}
	}
	if _, err := filesystem.Stat("/staged"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("stat after abort = %v, want ErrNotExist", err)
	}
}

func TestPostgresStreamAbortReleasesLease(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	handle, err := filesystem.CreateContext(context.Background(), "/leased", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Write([]byte("staged")); err != nil {
		t.Fatal(err)
	}
	var leases int
	if err := pg.db.QueryRow(`SELECT count(*) FROM vfs_leases WHERE volume = $1 AND resource = $2`,
		pg.volume, "path:/leased").Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 1 {
		t.Fatalf("leases while staging = %d, want 1", leases)
	}
	if err := handle.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := pg.db.QueryRow(`SELECT count(*) FROM vfs_leases WHERE volume = $1 AND resource = $2`,
		pg.volume, "path:/leased").Scan(&leases); err != nil {
		t.Fatal(err)
	}
	if leases != 0 {
		t.Fatalf("leases after abort = %d, want 0", leases)
	}
}

func TestPostgresFailedStagedWriteDoesNotPublish(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	if err := filesystem.WriteFile("/file", []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	handle, err := pg.stage(context.Background(), "/file", 0o600, -1, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	staged := handle.(*pgWriteFile)
	if err := staged.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pg.publishStaged(handle, "/file", []byte("replacement")); err == nil {
		t.Fatal("failed staged write reported success")
	}
	data, err := filesystem.ReadFile("/file")
	if err != nil || string(data) != "original" {
		t.Fatalf("content after failed staged write = %q, %v", data, err)
	}
}

func TestPostgresStreamReadReleasesPin(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	if err := filesystem.WriteFile("/pinned", []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	handle, err := filesystem.OpenContext(context.Background(), "/pinned")
	if err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 3)
	if _, err := io.ReadFull(handle, buffer); err != nil {
		t.Fatal(err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	var pins int
	if err := pg.db.QueryRow(`SELECT count(*) FROM vfs_pins WHERE volume = $1`, pg.volume).Scan(&pins); err != nil {
		t.Fatal(err)
	}
	if pins != 0 {
		t.Fatalf("pins after close = %d, want 0", pins)
	}
}

// A failed publish must release the reserved name of an exclusive create: no
// empty placeholder may survive.
func TestStreamExclusiveFailedPublishReleasesName(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			ctx, cancel := context.WithCancel(context.Background())
			handle, err := filesystem.CreateContext(ctx, "/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := handle.Write([]byte("staged")); err != nil {
				t.Fatal(err)
			}
			cancel()
			if err := handle.Close(); err == nil {
				t.Fatal("close after cancellation reported success")
			}
			if _, err := filesystem.Stat("/lock"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("stat after failed exclusive publish = %v, want ErrNotExist", err)
			}
			replacement, err := filesystem.CreateContext(context.Background(), "/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if err != nil {
				t.Fatalf("exclusive create after failed publish = %v", err)
			}
			if err := replacement.Abort(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPostgresExclusivePublishFailureReleasesName(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	handle, err := filesystem.CreateContext(context.Background(), "/fenced", WriteOptions{Perm: 0o600, Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	staged := handle.(*pgWriteFile)
	if _, err := handle.Write([]byte("staged")); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.db.Exec(`DELETE FROM vfs_leases WHERE volume = $1 AND token = $2`, pg.volume, staged.token); err != nil {
		t.Fatal(err)
	}
	if err := handle.Close(); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("close after lease loss = %v, want ErrLeaseLost", err)
	}
	if _, err := filesystem.Stat("/fenced"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("stat after failed exclusive publish = %v, want ErrNotExist", err)
	}
}

// failPutStore fails every upload once armed.
type failPutStore struct {
	ObjectStore
	fail bool
}

func (s *failPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error {
	if s.fail {
		return errors.New("object store unavailable")
	}
	return s.ObjectStore.Put(ctx, key, body, size, sha256Hex)
}

// A publish that fails after staging (here: object upload) must release the
// reserved name of an exclusive create.
func TestPostgresExclusiveUploadFailureReleasesName(t *testing.T) {
	store := &failPutStore{ObjectStore: NewMemoryObjectStore()}
	filesystem := openTestPostgresWith(t, store)
	handle, err := filesystem.CreateContext(context.Background(), "/big", WriteOptions{Perm: 0o600, Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Write(bytes.Repeat([]byte("x"), 1024)); err != nil {
		t.Fatal(err)
	}
	store.fail = true
	if err := handle.Close(); err == nil {
		t.Fatal("close with failing object store reported success")
	}
	if _, err := filesystem.Stat("/big"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("stat after failed exclusive publish = %v, want ErrNotExist", err)
	}
}
