package vfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func searchTestFS(t *testing.T) FS {
	t.Helper()
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { filesystem.Close() })
	files := map[string]string{
		"/main.go":                   "package main\n\nfunc main() {\n\tprintln(\"hello\")\n}\n",
		"/lib/utils.go":              "package lib\n\nfunc Add(a, b int) int { return a + b }\n",
		"/lib/helper.go":             "package lib\n\nfunc helper() {}\n",
		"/README.md":                 "# Project\n\nThis is a Go project.\n",
		"/.hidden/data.go":           "package hidden\n\nfunc Secret() string { return \"shh\" }\n",
		"/node_modules/pkg/index.js": "module.exports = function hello() { console.log('hi'); }\n",
		"/data/binary.bin":           "ELF\x00\x00binary content with func match",
		"/sub/note.txt":              "hello world\nfoo bar\nhello again\n",
	}
	for name, content := range files {
		if err := filesystem.WriteFile(name, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return filesystem
}

func searchPaths(matches []SearchMatch) []string {
	paths := make([]string, 0, len(matches))
	for _, m := range matches {
		paths = append(paths, m.Path)
	}
	return paths
}

func containsPath(matches []SearchMatch, want string) bool {
	for _, m := range matches {
		if m.Path == want {
			return true
		}
	}
	return false
}

func TestSearcherGlob(t *testing.T) {
	searcher := NewSearcher(searchTestFS(t))
	ctx := context.Background()

	cases := []struct {
		glob string
		want []string
	}{
		{"**/*.go", []string{"main.go", "lib/utils.go", "lib/helper.go"}},
		{"*.go", []string{"main.go"}},
		{"lib/**", []string{"lib/utils.go", "lib/helper.go"}},
		{"**/note.txt", []string{"sub/note.txt"}},
		{"", []string{"main.go", "lib/utils.go", "lib/helper.go", "README.md", "node_modules/pkg/index.js", "data/binary.bin", "sub/note.txt"}},
	}
	for _, c := range cases {
		matches, err := searcher.Search(ctx, "/", c.glob, "", 0, 0, false)
		if err != nil {
			t.Fatalf("glob %q: %v", c.glob, err)
		}
		for _, want := range c.want {
			if !containsPath(matches, want) {
				t.Errorf("glob %q = %v, missing %q", c.glob, searchPaths(matches), want)
			}
		}
		if len(matches) != len(c.want) {
			t.Errorf("glob %q = %v, want exactly %v", c.glob, searchPaths(matches), c.want)
		}
	}

	// 隐藏条目始终跳过；子目录根给出相对路径。
	matches, err := searcher.Search(ctx, "/lib", "**/*.go", "", 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 2 || containsPath(matches, ".hidden/data.go") || containsPath(matches, "lib/utils.go") {
		t.Fatalf("subdir glob = %v", searchPaths(matches))
	}

	// limit 截断。
	matches, err = searcher.Search(ctx, "/", "**/*.go", "", 2, 0, false)
	if err != nil || len(matches) != 2 {
		t.Fatalf("limit = %v, %v", searchPaths(matches), err)
	}
}

func TestSearcherGrep(t *testing.T) {
	searcher := NewSearcher(searchTestFS(t))
	ctx := context.Background()

	matches, err := searcher.Search(ctx, "/", "", `hello`, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string][]SearchMatch{}
	for _, m := range matches {
		byPath[m.Path] = append(byPath[m.Path], m)
	}
	if len(byPath) != 2 {
		t.Fatalf("grep paths = %v, want main.go and sub/note.txt only", searchPaths(matches))
	}
	if main := byPath["main.go"]; len(main) != 1 || main[0].LineNum != 4 || main[0].Column != 11 || main[0].Line != "\tprintln(\"hello\")" {
		t.Errorf("main.go matches = %+v", main)
	}
	if note := byPath["sub/note.txt"]; len(note) != 2 || note[0].LineNum != 1 || note[1].LineNum != 3 {
		t.Errorf("note.txt matches = %+v", note)
	}
	// node_modules、隐藏目录与二进制文件都不进入 grep。
	for _, skipped := range []string{"node_modules/pkg/index.js", ".hidden/data.go", "data/binary.bin"} {
		if containsPath(matches, skipped) {
			t.Errorf("grep must skip %q: %v", skipped, searchPaths(matches))
		}
	}

	// glob 先过滤，再逐行匹配；ignore_case 只影响内容匹配。
	matches, err = searcher.Search(ctx, "/", "**/*.md", `PROJECT`, 0, 0, false)
	if err != nil || len(matches) != 0 {
		t.Fatalf("case-sensitive = %v, %v", searchPaths(matches), err)
	}
	matches, err = searcher.Search(ctx, "/", "**/*.md", `PROJECT`, 0, 0, true)
	if err != nil || len(matches) != 2 || matches[0].Path != "README.md" || matches[0].LineNum != 1 || matches[1].LineNum != 3 {
		t.Fatalf("ignore_case = %+v, %v", matches, err)
	}

	// limit 在命中数上截断。
	matches, err = searcher.Search(ctx, "/", "", `hello`, 1, 0, false)
	if err != nil || len(matches) != 1 {
		t.Fatalf("limit = %+v, %v", matches, err)
	}

	if _, err := searcher.Search(ctx, "/", "", `[unclosed`, 0, 0, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid regex = %v, want ErrInvalid", err)
	}
	// 无命中返回非 nil 空切片（HTTP 层序列化成 [] 而不是 null）。
	if matches, err := searcher.Search(ctx, "/", "", `no-such-content`, 0, 0, false); err != nil || matches == nil || len(matches) != 0 {
		t.Fatalf("no-hit grep = %#v, %v; want empty non-nil", matches, err)
	}
}

func TestSearcherRootErrors(t *testing.T) {
	searcher := NewSearcher(searchTestFS(t))
	ctx := context.Background()

	if _, err := searcher.Search(ctx, "/missing", "*", "", 0, 0, false); !errors.Is(err, ErrNotExist) {
		t.Errorf("missing root = %v, want not-exist", err)
	}
	for _, root := range []string{"../escape", "relative", "/a/../b", "/a//b", ""} {
		if _, err := searcher.Search(ctx, root, "*", "", 0, 0, false); !errors.Is(err, ErrInvalid) {
			t.Errorf("root %q = %v, want invalid", root, err)
		}
	}
	if _, err := searcher.Search(nil, "/", "*", "", 0, 0, false); !errors.Is(err, ErrInvalid) { //nolint:staticcheck // nil ctx is the case under test
		t.Errorf("nil ctx = %v, want invalid", err)
	}

	// 根本身是文件：单条命中，路径为文件名。
	matches, err := searcher.Search(ctx, "/main.go", "*.go", "", 0, 0, false)
	if err != nil || len(matches) != 1 || matches[0].Path != "main.go" {
		t.Fatalf("file root = %+v, %v", matches, err)
	}

	// 取消的 ctx 中断走查。
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := searcher.Search(cancelled, "/", "**/*", "", 0, 0, false); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ctx = %v, want context.Canceled", err)
	}
}

func TestSearcherOrder(t *testing.T) {
	root := t.TempDir()
	filesystem, err := Open(context.Background(), Config{Backend: BackendLocal, Local: LocalConfig{Root: root}})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	for _, name := range []string{"/old.txt", "/new.txt", "/mid.txt"} {
		if err := filesystem.WriteFile(name, []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	times := map[string]time.Time{
		"old.txt": time.Unix(100, 0),
		"mid.txt": time.Unix(200, 0),
		"new.txt": time.Unix(300, 0),
	}
	for name, mod := range times {
		if err := os.Chtimes(filepath.Join(root, name), mod, mod); err != nil {
			t.Fatal(err)
		}
	}
	matches, err := NewSearcher(filesystem).Search(context.Background(), "/", "*.txt", "", 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(searchPaths(matches), ","); got != "new.txt,mid.txt,old.txt" {
		t.Fatalf("order = %s, want newest first", got)
	}
}

type countingSearchFS struct {
	FS
	read int64
}

type countingSearchFile struct {
	File
	owner *countingSearchFS
}

func (f *countingSearchFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	f.owner.read += int64(n)
	return n, err
}

func (f *countingSearchFS) OpenContext(ctx context.Context, name string) (File, error) {
	file, err := f.FS.OpenContext(ctx, name)
	if err != nil {
		return nil, err
	}
	return &countingSearchFile{File: file, owner: f}, nil
}

func lowerSearchLimit(t *testing.T, target *int, value int) {
	t.Helper()
	old := *target
	*target = value
	t.Cleanup(func() { *target = old })
}

func TestSearcherGuardrails(t *testing.T) {
	ctx := context.Background()

	t.Run("depth", func(t *testing.T) {
		lowerSearchLimit(t, &searchDefaultDepth, 2)
		matches, err := NewSearcher(searchTestFS(t)).Search(ctx, "/", "", `hello`, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		// /sub/note.txt 在深度 2，/lib 下的文件没有 hello；深度 3 起不再进入。
		if !containsPath(matches, "sub/note.txt") {
			t.Errorf("depth 2 must include sub/note.txt: %v", searchPaths(matches))
		}
		deep, err := NewSearcher(searchTestFS(t)).Search(ctx, "/", "**/*.go", "", 0, 1, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(deep) != 1 || deep[0].Path != "main.go" {
			t.Errorf("depth 1 = %v, want only root files", searchPaths(deep))
		}
	})

	t.Run("file cap", func(t *testing.T) {
		lowerSearchLimit(t, &searchMaxFiles, 2)
		matches, err := NewSearcher(searchTestFS(t)).Search(ctx, "/", "**/*", "", 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) > 2 {
			t.Errorf("file cap not applied: %v", searchPaths(matches))
		}
	})

	t.Run("large file streamed", func(t *testing.T) {
		lowerSearchLimit(t, &searchGrepReadLimit, 1024)
		filesystem := searchTestFS(t)
		var body strings.Builder
		for i := 1; i <= 200; i++ {
			fmt.Fprintf(&body, "line %d padding padding padding\n", i)
		}
		body.WriteString("NEEDLE at the end\n")
		if err := filesystem.WriteFile("/big.txt", []byte(body.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		matches, err := NewSearcher(filesystem).Search(ctx, "/", "big.txt", `NEEDLE`, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) != 1 || matches[0].LineNum != 201 || matches[0].Column != 1 {
			t.Fatalf("streamed matches = %+v", matches)
		}
	})

	t.Run("grep limit stops streaming", func(t *testing.T) {
		lowerSearchLimit(t, &searchGrepReadLimit, 64)
		lowerSearchLimit(t, &searchSniffBytes, 16)
		filesystem := searchTestFS(t)
		body := strings.Repeat("hit\n", 1000)
		if err := filesystem.WriteFile("/hits.txt", []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		counted := &countingSearchFS{FS: filesystem}
		matches, err := NewSearcher(counted).Search(ctx, "/hits.txt", "", "hit", 1, 0, false)
		if err != nil || len(matches) != 1 {
			t.Fatalf("limited matches = %+v, %v", matches, err)
		}
		if counted.read >= int64(len(body)) {
			t.Fatalf("limit 1 read the whole file: %d/%d bytes", counted.read, len(body))
		}
	})

	t.Run("large binary skipped", func(t *testing.T) {
		lowerSearchLimit(t, &searchGrepReadLimit, 1024)
		filesystem := searchTestFS(t)
		body := append([]byte("ELF\x00\x00"), []byte(strings.Repeat("binary payload ", 400))...)
		if err := filesystem.WriteFile("/big.bin", body, 0o644); err != nil {
			t.Fatal(err)
		}
		matches, err := NewSearcher(filesystem).Search(ctx, "/", "big.bin", `binary`, 0, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) != 0 {
			t.Fatalf("binary file must be skipped: %+v", matches)
		}
	})
}
