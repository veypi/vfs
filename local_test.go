package vfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalRejectsSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	secret := []byte("outside")
	if err := os.WriteFile(filepath.Join(outside, "secret"), secret, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Skipf("symlink is not available: %v", err)
	}
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	operations := []struct {
		name string
		run  func() error
	}{
		{name: "open", run: func() error {
			file, err := filesystem.Open("/link/secret")
			if file != nil {
				file.Close()
			}
			return err
		}},
		{name: "read", run: func() error { _, err := filesystem.ReadFile("/link/secret"); return err }},
		{name: "stat", run: func() error { _, err := filesystem.Stat("/link/secret"); return err }},
		{name: "readdir", run: func() error { _, err := filesystem.ReadDir("/link"); return err }},
		{name: "write", run: func() error { return filesystem.WriteFile("/link/new", []byte("bad"), 0o600) }},
		{name: "mkdir", run: func() error { return filesystem.MkdirAll("/link/new", 0o755) }},
		{name: "create", run: func() error {
			file, err := filesystem.CreateContext(context.Background(), "/link/new", WriteOptions{})
			if file != nil {
				file.Abort()
			}
			return err
		}},
		{name: "exclusive", run: func() error {
			file, err := filesystem.CreateContext(context.Background(), "/link/new", WriteOptions{Perm: 0o600, Exclusive: true})
			if file != nil {
				file.Abort()
			}
			return err
		}},
		{name: "remove", run: func() error { return filesystem.Remove("/link/secret") }},
		{name: "removeall", run: func() error { return filesystem.RemoveAll("/link") }},
		{name: "rename source", run: func() error { return filesystem.Rename("/link/secret", "/copy") }},
		{name: "rename destination", run: func() error { return filesystem.Rename("/copy", "/link/secret") }},
	}
	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			if err := operation.run(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("error = %v, want ErrInvalid", err)
			}
		})
	}
	actual, err := os.ReadFile(filepath.Join(outside, "secret"))
	if err != nil || string(actual) != string(secret) {
		t.Fatalf("outside file = %q, %v", actual, err)
	}
	if _, err := os.Stat(filepath.Join(outside, "new")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside write escaped root: %v", err)
	}
}

func TestLocalCloseKeepsOpenHandles(t *testing.T) {
	root := t.TempDir()
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root}})
	if err != nil {
		t.Fatal(err)
	}
	if err := filesystem.WriteFile("/open", []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	readHandle, err := filesystem.Open("/open")
	if err != nil {
		t.Fatal(err)
	}
	writeHandle, err := filesystem.CreateContext(context.Background(), "/pending", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeHandle.Write([]byte("pending")); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := filesystem.Stat("/open"); !errors.Is(err, ErrClosed) {
		t.Fatalf("stat after close = %v", err)
	}
	buffer := make([]byte, 7)
	if _, err := readHandle.(File).ReadAt(buffer, 0); err != nil || string(buffer) != "content" {
		t.Fatalf("old read after close = %q, %v", buffer, err)
	}
	if err := readHandle.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeHandle.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root}})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if actual, err := second.ReadFile("/pending"); err != nil || string(actual) != "pending" {
		t.Fatalf("old write publication = %q, %v", actual, err)
	}
}

func TestLocalSyncDirectories(t *testing.T) {
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir(), SyncDirectories: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	if err := filesystem.WriteFile("/a/b/file", []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	created, err := filesystem.CreateContext(context.Background(), "/a/b/created", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := created.Write([]byte("created")); err != nil {
		t.Fatal(err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	exclusive, err := filesystem.CreateContext(context.Background(), "/a/b/lock", WriteOptions{Perm: 0o600, Exclusive: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := exclusive.Write([]byte("lock")); err != nil {
		t.Fatal(err)
	}
	if err := exclusive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Rename("/a/b/file", "/c/moved"); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Remove("/c/moved"); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.MkdirAll("/x/y", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.RemoveAll("/a"); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.RemoveAll("/missing"); err != nil {
		t.Fatal(err)
	}
}

func TestLocalSyncRejectsOutsideDirectory(t *testing.T) {
	root := t.TempDir()
	if err := syncLocalDirectories(root, root); err != nil {
		t.Fatal(err)
	}
	if err := syncLocalDirectories(root, t.TempDir()); !errors.Is(err, ErrInvalid) {
		t.Fatalf("outside sync error = %v", err)
	}
}
