package vfs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type testBackend struct {
	name string
	open func(t *testing.T) FS
}

func testBackends(t *testing.T) []testBackend {
	backends := []testBackend{{name: "local", open: func(t *testing.T) FS {
		filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir()}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { filesystem.Close() })
		return filesystem
	}}}
	backends = append(backends, testBackend{name: "postgres", open: openTestPostgres})
	return backends
}

func openTestPostgres(t *testing.T) FS {
	return openTestPostgresWith(t, NewMemoryObjectStore())
}

func openTestPostgresWith(t *testing.T, objects ObjectStore) FS {
	dsn := os.Getenv("VFS_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("VFS_TEST_PG_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	volume, err := newID("test")
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := Open(context.Background(), Config{
		Backend: BackendPostgres, Volume: volume,
		Postgres: PostgresConfig{DB: db, Objects: objects, InlineMax: 64, LeaseTTL: 200 * time.Millisecond},
	})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		filesystem.Close()
		for _, table := range []string{"vfs_pins", "vfs_leases", "vfs_dentries", "vfs_inodes", "vfs_blobs"} {
			db.Exec(`DELETE FROM `+table+` WHERE volume = $1`, volume)
		}
		db.Exec(`DELETE FROM vfs_volumes WHERE id = $1`, volume)
		db.Close()
	})
	return filesystem
}

func TestFileContract(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			root, err := filesystem.Stat("/")
			if err != nil || !root.IsDir() {
				t.Fatalf("root = %v, %v", root, err)
			}
			if err := filesystem.WriteFile("/notes/a.txt", []byte("first"), 0o640); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/notes/a.txt")
			if err != nil || string(data) != "first" {
				t.Fatalf("read = %q, %v", data, err)
			}
			info, err := filesystem.Stat("/notes/a.txt")
			if err != nil || info.Size() != 5 || info.Name() != "a.txt" {
				t.Fatalf("stat = %v, %v", info, err)
			}
			entries, err := filesystem.ReadDir("/notes")
			if err != nil || len(entries) != 1 || entries[0].Name() != "a.txt" {
				t.Fatalf("readdir = %v, %v", entries, err)
			}
			opened, err := filesystem.Open("/notes/a.txt")
			if err != nil {
				t.Fatal(err)
			}
			file := opened.(File)
			if _, err := file.Seek(1, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			buffer := make([]byte, 2)
			if _, err := io.ReadFull(file, buffer); err != nil || string(buffer) != "ir" {
				t.Fatalf("read handle = %q, %v", buffer, err)
			}
			if _, err := file.ReadAt(buffer, 3); err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			if string(buffer) != "st" {
				t.Fatalf("ReadAt = %q", buffer)
			}
			if err := filesystem.WriteFile("/notes/a.txt", []byte("second"), 0o600); err != nil {
				t.Fatal(err)
			}
			oldData, err := io.ReadAll(file)
			if err != nil {
				t.Fatal(err)
			}
			if string(oldData) != "st" {
				t.Fatalf("old handle read = %q", oldData)
			}
			file.Close()
			current, _ := filesystem.ReadFile("/notes/a.txt")
			if string(current) != "second" {
				t.Fatalf("current = %q", current)
			}
			hash, err := fileSHA256ForTest(current)
			if err != nil {
				t.Fatal(err)
			}
			if err := filesystem.WriteFileIfHash("/notes/a.txt", hash, []byte("third"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := filesystem.WriteFileIfHash("/notes/a.txt", hash, []byte("bad"), 0o600); !errors.Is(err, ErrConflict) {
				t.Fatalf("stale hash error = %v", err)
			}
			current, _ = filesystem.ReadFile("/notes/a.txt")
			if string(current) != "third" {
				t.Fatalf("after conflict = %q", current)
			}
		})
	}
}

func TestCreateAndExclusiveContract(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			file, err := filesystem.CreateContext(context.Background(), "/work/item.txt", WriteOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := filesystem.ReadFile("/work/item.txt")
			if err != nil || string(data) != "hello" {
				t.Fatalf("created = %q, %v", data, err)
			}
			exclusive, err := filesystem.CreateContext(context.Background(), "/work/lock", WriteOptions{Perm: 0o600, Exclusive: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := exclusive.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.CreateContext(context.Background(), "/work/lock", WriteOptions{Perm: 0o600, Exclusive: true}); !errors.Is(err, ErrExist) {
				t.Fatalf("second exclusive = %v", err)
			}
			if err := exclusive.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDirectoryContract(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.MkdirAll("/a/b/c", 0o755); err != nil {
				t.Fatal(err)
			}
			if err := filesystem.WriteFile("/a/b/c/file", []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := filesystem.Rename("/a/b", "/moved/tree"); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.Stat("/a/b/c/file"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("old path = %v", err)
			}
			if data, err := filesystem.ReadFile("/moved/tree/c/file"); err != nil || string(data) != "x" {
				t.Fatalf("new path = %q, %v", data, err)
			}
			if err := filesystem.Remove("/moved"); !errors.Is(err, ErrNotEmpty) {
				t.Fatalf("remove non-empty = %v", err)
			}
			if err := filesystem.RemoveAll("/moved"); err != nil {
				t.Fatal(err)
			}
			if _, err := filesystem.Stat("/moved/tree/c/file"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("removed path = %v", err)
			}
			if err := filesystem.RemoveAll("/missing"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConcurrentConditionalWrite(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/race", []byte("start"), 0o600); err != nil {
				t.Fatal(err)
			}
			hash, _ := fileSHA256ForTest([]byte("start"))
			start := make(chan struct{})
			errorsCh := make(chan error, 2)
			var wg sync.WaitGroup
			for _, content := range []string{"left", "right"} {
				wg.Add(1)
				go func(content string) {
					defer wg.Done()
					<-start
					errorsCh <- filesystem.WriteFileIfHash("/race", hash, []byte(content), 0o600)
				}(content)
			}
			close(start)
			wg.Wait()
			close(errorsCh)
			succeeded, conflicts := 0, 0
			for err := range errorsCh {
				if err == nil {
					succeeded++
				} else if errors.Is(err, ErrConflict) {
					conflicts++
				} else {
					t.Fatalf("unexpected error: %v", err)
				}
			}
			if succeeded != 1 || conflicts != 1 {
				t.Fatalf("succeeded=%d conflicts=%d", succeeded, conflicts)
			}
		})
	}
}

func TestPostgresLargeObjectGCAndFencing(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	data := []byte(strings.Repeat("0123456789abcdef", 32))
	if err := filesystem.WriteFile("/large", data, 0o600); err != nil {
		t.Fatal(err)
	}
	opened, err := filesystem.Open("/large")
	if err != nil {
		t.Fatal(err)
	}
	file := opened.(File)
	buffer := make([]byte, 8)
	if _, err := file.ReadAt(buffer, 8); err != nil {
		t.Fatal(err)
	}
	if string(buffer) != "89abcdef" {
		t.Fatalf("range = %q", buffer)
	}
	if err := filesystem.WriteFile("/large", []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 0 {
		t.Fatalf("GC with open pin = %d, %v", removed, err)
	}
	file.Close()
	removed, err := filesystem.CollectGarbage(context.Background(), 0)
	if err != nil || removed == 0 {
		t.Fatalf("GC after close = %d, %v", removed, err)
	}
	write, err := filesystem.CreateContext(context.Background(), "/fenced", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	staged := write.(*pgWriteFile)
	if _, err := pg.db.Exec(`DELETE FROM vfs_leases WHERE volume = $1 AND token = $2`, pg.volume, staged.token); err != nil {
		t.Fatal(err)
	}
	if _, err := write.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := write.Close(); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("lost lease close = %v", err)
	}
}

func TestContextCancellationContract(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := filesystem.WriteFileContext(ctx, "/cancelled", []byte("x"), 0o600); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled write = %v", err)
			}
			if _, err := filesystem.ReadFileContext(ctx, "/cancelled"); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled read = %v", err)
			}
			if err := filesystem.WriteFileContext(nil, "/invalid", nil, 0o600); !errors.Is(err, ErrInvalid) {
				t.Fatalf("nil write context = %v", err)
			}
			if _, err := filesystem.ReadFileContext(nil, "/invalid"); !errors.Is(err, ErrInvalid) {
				t.Fatalf("nil read context = %v", err)
			}
		})
	}
}

func TestCollectGarbageContextContract(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if _, err := filesystem.CollectGarbage(nil, 0); !errors.Is(err, ErrInvalid) {
				t.Fatalf("nil GC context = %v", err)
			}
			if _, err := filesystem.CollectGarbage(context.Background(), -time.Second); !errors.Is(err, ErrInvalid) {
				t.Fatalf("negative GC age = %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := filesystem.CollectGarbage(ctx, 0); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled GC = %v", err)
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := Open(nil, Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir()}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil open context = %v", err)
	}
	if _, err := Open(context.Background(), Config{Backend: "unknown"}); err == nil {
		t.Fatal("unknown backend accepted")
	}
	if _, err := Open(context.Background(), Config{Backend: BackendLocal}); err == nil {
		t.Fatal("empty local root accepted")
	}
	if _, err := Open(context.Background(), Config{Backend: BackendLocal, Volume: "bad/volume", Local: LocalConfig{Root: t.TempDir()}}); err == nil {
		t.Fatal("invalid volume accepted")
	}
}

func fileSHA256ForTest(data []byte) (string, error) {
	file, err := os.CreateTemp("", "vfs-hash-")
	if err != nil {
		return "", err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err := file.Write(data); err != nil {
		file.Close()
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	return fileSHA256(name)
}

func ExampleOpen() {
	root, err := os.MkdirTemp("", "vfs-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(root)
	filesystem, err := Open(context.Background(), Config{
		Backend: BackendLocal,
		Local:   LocalConfig{Root: root},
	})
	if err != nil {
		panic(err)
	}
	defer filesystem.Close()
	if err := filesystem.WriteFile("/hello.txt", []byte("hello"), 0o644); err != nil {
		panic(err)
	}
	fmt.Println("ok")
	// Output: ok
}
