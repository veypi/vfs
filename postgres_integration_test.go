package vfs

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

func TestPostgresTwoInstances(t *testing.T) {
	dsn := os.Getenv("VFS_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("VFS_TEST_PG_DSN is not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	volume, err := newID("shared")
	if err != nil {
		t.Fatal(err)
	}
	objects := NewMemoryObjectStore()
	openInstance := func() FS {
		filesystem, err := Open(context.Background(), Config{
			Backend: BackendPostgres, Volume: volume,
			Postgres: PostgresConfig{DB: db, Objects: objects, InlineMax: 32, LeaseTTL: 200 * time.Millisecond},
		})
		if err != nil {
			t.Fatal(err)
		}
		return filesystem
	}
	first := openInstance()
	second := openInstance()
	defer first.Close()
	defer second.Close()
	defer func() {
		for _, table := range []string{"vfs_pins", "vfs_leases", "vfs_dentries", "vfs_inodes", "vfs_blobs"} {
			db.Exec(`DELETE FROM `+table+` WHERE volume = $1`, volume)
		}
		db.Exec(`DELETE FROM vfs_volumes WHERE id = $1`, volume)
	}()
	if err := first.WriteFile("/shared", []byte("from-first"), 0o600); err != nil {
		t.Fatal(err)
	}
	data, err := second.ReadFile("/shared")
	if err != nil || string(data) != "from-first" {
		t.Fatalf("second read = %q, %v", data, err)
	}
	hash, _ := fileSHA256ForTest(data)
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i, filesystem := range []FS{first, second} {
		wg.Add(1)
		go func(i int, filesystem FS) {
			defer wg.Done()
			<-start
			content := "left-long"
			if i == 1 {
				content = "right-long"
			}
			results <- filesystem.WriteFileIfHash("/shared", hash, []byte(content), 0o600)
		}(i, filesystem)
	}
	close(start)
	wg.Wait()
	close(results)
	succeeded, conflicts := 0, 0
	for err := range results {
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
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := second.ReadFile("/shared"); err != nil {
		t.Fatalf("second instance was affected by first close: %v", err)
	}
}
