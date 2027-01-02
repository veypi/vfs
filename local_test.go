package vfs

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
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

func TestLocalLockPathsDeduplicatesKeys(t *testing.T) {
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	lf, ok := filesystem.(*localFS)
	if !ok {
		t.Fatalf("local filesystem concrete type = %T", filesystem)
	}

	unlock := lf.lockPaths("a", "a", "b")
	lf.locksMu.Lock()
	lockedEntries := len(lf.locks)
	lf.locksMu.Unlock()
	if lockedEntries != 2 {
		t.Fatalf("lock table entries while holding = %d, want 2", lockedEntries)
	}
	unlock()
	lf.locksMu.Lock()
	remaining := len(lf.locks)
	lf.locksMu.Unlock()
	if remaining != 0 {
		t.Fatalf("lock table entries after unlock = %d, want 0", remaining)
	}

	// 重复路径与重叠路径并发时仍须互斥，且全部结束后不残留锁表项。
	const workers = 16
	counter := 0
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			unlock := lf.lockPaths("/shared", "/other", "/shared")
			defer unlock()
			value := counter
			// 让出调度放大交错窗口，验证同 key 重复传参仍互斥。
			for spin := 0; spin < (i%3)+1; spin++ {
				runtime.Gosched()
			}
			counter = value + 1
		}(i)
	}
	wg.Wait()
	if counter != workers {
		t.Fatalf("counter under lock = %d, want %d", counter, workers)
	}
	lf.locksMu.Lock()
	defer lf.locksMu.Unlock()
	if len(lf.locks) != 0 {
		t.Fatalf("residual lock table entries = %d, want 0", len(lf.locks))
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

func TestLocalErrorsCarryOnlyLogicalPathOnce(t *testing.T) {
	root := t.TempDir()
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root, SyncDirectories: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()

	checkClean := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if strings.Contains(err.Error(), root) {
			t.Fatalf("error leaks host root %q: %v", root, err)
		}
		count := 0
		for cur := err; cur != nil; {
			pe, ok := cur.(*fs.PathError)
			if !ok {
				break
			}
			count++
			if strings.Contains(pe.Path, root) {
				t.Fatalf("PathError.Path leaks host path: %q", pe.Path)
			}
			cur = pe.Err
		}
		if count != 1 {
			t.Fatalf("PathError depth = %d, want exactly 1 (%v)", count, err)
		}
	}

	t.Run("stat missing", func(t *testing.T) {
		_, err := filesystem.Stat("/missing")
		checkClean(t, err)
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("stat error = %v, want ErrNotExist preserved", err)
		}
	})
	t.Run("open missing", func(t *testing.T) {
		_, err := filesystem.Open("/missing/sub")
		checkClean(t, err)
	})
	t.Run("read missing", func(t *testing.T) {
		_, err := filesystem.ReadFile("/missing")
		checkClean(t, err)
	})
	t.Run("read file as dir", func(t *testing.T) {
		if err := filesystem.WriteFile("/file", []byte("abc"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := filesystem.ReadDir("/file")
		checkClean(t, err)
		if !errors.Is(err, ErrNotDir) {
			t.Fatalf("ReadDir on file = %v, want ErrNotDir", err)
		}
	})
	t.Run("remove non-empty dir", func(t *testing.T) {
		if err := filesystem.WriteFile("/dir/child", []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		checkClean(t, filesystem.Remove("/dir"))
	})
	t.Run("rename missing", func(t *testing.T) {
		checkClean(t, filesystem.Rename("/no-such", "/also-missing/sub"))
	})
	t.Run("create on missing-parent conflict", func(t *testing.T) {
		if err := filesystem.WriteFile("/blocker", []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		st, err := filesystem.CreateContext(context.Background(), "/blocker/sub", WriteOptions{})
		if st != nil {
			st.Abort()
		}
		checkClean(t, err)
	})
	t.Run("handle close rename failure", func(t *testing.T) {
		// 在 Create 之后把目标父路径替换成普通文件，迫使发布阶段 Rename 失败。
		st, err := filesystem.CreateContext(context.Background(), "/race/target", WriteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(filepath.Join(root, "race")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "race"), []byte("now a file"), 0o600); err != nil {
			t.Fatal(err)
		}
		checkClean(t, st.Close())
	})
	t.Run("read EOF stays bare io.EOF", func(t *testing.T) {
		f, err := filesystem.Open("/file")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		buf := make([]byte, 16)
		if _, err := f.Read(buf); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Read(buf); err != io.EOF {
			t.Fatalf("Read EOF = %v (%T), want bare io.EOF", err, err)
		}
	})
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
