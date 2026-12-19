package vfs

// sub_test.go —— 子树视图契约：同一份数据、两种根；非法路径不逃逸；
// 视图 Close 不关底层。

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"testing"
)

func newSubTestFS(t *testing.T) FS {
	t.Helper()
	fsys, err := Open(context.Background(), Config{
		Backend: BackendLocal,
		Local:   LocalConfig{Root: t.TempDir()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fsys.Close() })
	return fsys
}

func TestSubSharesDataBothWays(t *testing.T) {
	root := newSubTestFS(t)
	sub := Sub(root, "/public")

	if err := sub.WriteFile("/a.txt", []byte("from-sub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile("/public/b.txt", []byte("from-root"), 0o644); err != nil {
		t.Fatal(err)
	}

	if data, err := root.ReadFile("/public/a.txt"); err != nil || string(data) != "from-sub" {
		t.Fatalf("root read = %q, %v", data, err)
	}
	if data, err := sub.ReadFile("/b.txt"); err != nil || string(data) != "from-root" {
		t.Fatalf("sub read = %q, %v", data, err)
	}

	// 子视图根 = 整树 /public。
	entries, err := sub.ReadDir("/")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Name() != "a.txt" || entries[1].Name() != "b.txt" {
		t.Fatalf("sub root entries = %v", names(entries))
	}
	if info, err := sub.Stat("/"); err != nil || !info.IsDir() {
		t.Fatalf("sub root stat = %v, %v", info, err)
	}
}

func TestSubMapsMutations(t *testing.T) {
	root := newSubTestFS(t)
	sub := Sub(root, "/public")

	if err := sub.MkdirAll("/x/y", 0o755); err != nil {
		t.Fatal(err)
	}
	if info, err := root.Stat("/public/x/y"); err != nil || !info.IsDir() {
		t.Fatalf("mkdir not mapped: %v, %v", info, err)
	}
	if err := sub.WriteFile("/x/y/f.txt", []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := sub.Rename("/x/y/f.txt", "/x/y/g.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := root.ReadFile("/public/x/y/g.txt"); err != nil {
		t.Fatalf("rename not mapped: %v", err)
	}
	if err := sub.RemoveAll("/x"); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat("/public/x"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("removeall not mapped: %v", err)
	}
}

func TestSubStreamingHandles(t *testing.T) {
	root := newSubTestFS(t)
	sub := Sub(root, "/public")

	h, err := sub.CreateContext(context.Background(), "/s.bin", WriteOptions{Perm: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Write([]byte("streamed")); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := root.OpenContext(context.Background(), "/public/s.bin")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if closeErr := r.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || string(data) != "streamed" {
		t.Fatalf("streamed read = %q, %v", data, err)
	}
}

func TestSubRejectsEscapes(t *testing.T) {
	root := newSubTestFS(t)
	sub := Sub(root, "/public")

	for _, bad := range []string{"a.txt", "../escape.txt", "/../escape.txt", "/x/../../escape.txt"} {
		if err := sub.WriteFile(bad, []byte("x"), 0o644); err == nil {
			t.Fatalf("path %q must be rejected", bad)
		}
	}
	// 子树外不得被写入。
	if _, err := root.Stat("/escape.txt"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("escape landed outside subtree: %v", err)
	}
}

func TestSubCloseKeepsRootAlive(t *testing.T) {
	root := newSubTestFS(t)
	sub := Sub(root, "/public")
	if err := sub.WriteFile("/a.txt", []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := root.ReadFile("/public/a.txt"); err != nil {
		t.Fatalf("root must stay usable after sub Close: %v", err)
	}
}

func TestSubDegeneratePrefix(t *testing.T) {
	root := newSubTestFS(t)
	if got := Sub(root, "/"); got != root {
		t.Fatal(`Sub(root, "/") must return root itself`)
	}
	if got := Sub(root, ""); got != root {
		t.Fatal(`Sub(root, "") must return root itself`)
	}
	if got := Sub(nil, "/public"); got != nil {
		t.Fatal("Sub(nil, ...) must be nil")
	}
}

func names(entries []fs.DirEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}
