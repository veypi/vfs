package vfs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newHTTPTestServer(t *testing.T, filesystem FS, opts ...HTTPOption) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(NewHTTPHandler(filesystem, opts...))
	t.Cleanup(server.Close)
	return server
}

func httpDo(t *testing.T, method, url string, body io.Reader, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response, data
}

func httpStatus(t *testing.T, response *http.Response, data []byte, want int) {
	t.Helper()
	if response.StatusCode != want {
		t.Fatalf("status = %d, want %d (body %q)", response.StatusCode, want, data)
	}
}

func TestHTTPGetFileETagAndConditional(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file.txt", []byte("hello"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem)

			response, data := httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if string(data) != "hello" {
				t.Fatalf("body = %q", data)
			}
			etag := response.Header.Get("ETag")
			if !strings.HasPrefix(etag, `"sha256:`) {
				t.Fatalf("ETag = %q, want content hash", etag)
			}
			if got := response.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
				t.Fatalf("Content-Type = %q", got)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, map[string]string{"If-None-Match": etag})
			httpStatus(t, response, data, http.StatusNotModified)
			if len(data) != 0 {
				t.Fatalf("304 body = %q", data)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, map[string]string{"If-None-Match": `"sha256:0000000000000000000000000000000000000000000000000000000000000000"`})
			httpStatus(t, response, data, http.StatusOK)
		})
	}
}

func testContentHash(data []byte) string {
	digest := sha256.Sum256(data)
	return fmt.Sprintf("sha256:%x", digest[:])
}

type openSnapshotRaceFS struct {
	FS
	opens int
}

func (f *openSnapshotRaceFS) OpenContext(ctx context.Context, name string) (File, error) {
	f.opens++
	body := []byte("second-body")
	if f.opens == 2 {
		body = []byte("third-etag")
	}
	if err := f.FS.WriteFile(name, body, 0o644); err != nil {
		return nil, err
	}
	return f.FS.OpenContext(ctx, name)
}

func TestHTTPGetUsesOneFileSnapshot(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file.txt", []byte("old"), 0o644); err != nil {
				t.Fatal(err)
			}
			racing := &openSnapshotRaceFS{FS: filesystem}
			server := newHTTPTestServer(t, racing)
			response, data := httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if string(data) != "second-body" {
				t.Fatalf("body = %q", data)
			}
			wantETag := `"` + testContentHash(data) + `"`
			if got := response.Header.Get("ETag"); got != wantETag {
				t.Fatalf("ETag = %q, want body snapshot %q", got, wantETag)
			}
			if racing.opens != 1 {
				t.Fatalf("OpenContext calls = %d, want one snapshot", racing.opens)
			}
		})
	}
}

type ifNoneMatchRaceFS struct {
	FS
	replacement string
	once        bool
}

func (f *ifNoneMatchRaceFS) CreateContext(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
	if !f.once {
		f.once = true
		if err := f.FS.WriteFile(name, []byte(f.replacement), 0o644); err != nil {
			return nil, err
		}
	}
	return f.FS.CreateContext(ctx, name, options)
}

func TestHTTPPutIfNoneMatchCheckedAtPublish(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file.txt", []byte("initial"), 0o644); err != nil {
				t.Fatal(err)
			}
			racing := &ifNoneMatchRaceFS{FS: filesystem, replacement: "concurrent"}
			server := newHTTPTestServer(t, racing)
			forbidden := `"` + testContentHash([]byte("concurrent")) + `"`
			response, data := httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("requested"), map[string]string{"If-None-Match": forbidden})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			content, err := filesystem.ReadFile("/file.txt")
			if err != nil || string(content) != "concurrent" {
				t.Fatalf("content after rejected write = %q, %v", content, err)
			}
		})
	}
}

func TestHTTPRangeAndHead(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file.bin", []byte("0123456789"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem)

			response, data := httpDo(t, http.MethodGet, server.URL+"/file.bin", nil, map[string]string{"Range": "bytes=2-4"})
			httpStatus(t, response, data, http.StatusPartialContent)
			if string(data) != "234" {
				t.Fatalf("range body = %q, want 234", data)
			}
			if got := response.Header.Get("Content-Range"); got != "bytes 2-4/10" {
				t.Fatalf("Content-Range = %q", got)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/file.bin", nil, map[string]string{"Range": "bytes=20-30"})
			httpStatus(t, response, data, http.StatusRequestedRangeNotSatisfiable)

			response, data = httpDo(t, http.MethodHead, server.URL+"/file.bin", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if len(data) != 0 {
				t.Fatalf("HEAD body = %q", data)
			}
			if response.Header.Get("ETag") == "" {
				t.Fatal("HEAD response has no ETag")
			}
		})
	}
}

func TestHTTPNotFoundAndInvalidPath(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			server := newHTTPTestServer(t, filesystem)

			response, data := httpDo(t, http.MethodGet, server.URL+"/missing.txt", nil, nil)
			httpStatus(t, response, data, http.StatusNotFound)

			// 尾部斜杠只剥一层，路径本身不做归一：含 ".."、"." 或空段的路径直接 400。
			for _, bad := range []string{"/a/../b", "/a//b", "/a/./b"} {
				response, data = httpDo(t, http.MethodGet, server.URL+bad, nil, nil)
				httpStatus(t, response, data, http.StatusBadRequest)
			}
		})
	}
}

func TestHTTPDirectoryListing(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/dir/a.txt", []byte("a"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := filesystem.WriteFile("/dir/sub/b.txt", []byte("bb"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem, WithMaxDepth(2))

			response, data := httpDo(t, http.MethodGet, server.URL+"/dir", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			var entry ItemEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			if !entry.Dir || len(entry.Items) != 2 {
				t.Fatalf("listing = %+v", entry)
			}
			for _, item := range entry.Items {
				if item.Name == "sub" && len(item.Items) != 0 {
					t.Fatalf("depth 1 listing must not expand sub: %+v", item)
				}
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?depth=2", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			entry = ItemEntry{}
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			found := false
			for _, item := range entry.Items {
				if item.Name == "sub" && len(item.Items) == 1 && item.Items[0].Name == "b.txt" && item.Items[0].Size == 2 {
					found = true
				}
			}
			if !found {
				t.Fatalf("depth 2 listing = %+v", entry)
			}

			// depth 被 WithMaxDepth 封顶。
			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?depth=9", nil, nil)
			httpStatus(t, response, data, http.StatusOK)

			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?depth=0", nil, nil)
			httpStatus(t, response, data, http.StatusBadRequest)

			response, data = httpDo(t, http.MethodHead, server.URL+"/dir", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if len(data) != 0 {
				t.Fatalf("HEAD listing body = %q", data)
			}
		})
	}
}

func TestHTTPPutCreateAndReplace(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			server := newHTTPTestServer(t, filesystem)

			response, data := httpDo(t, http.MethodPut, server.URL+"/new.txt", strings.NewReader("first"), nil)
			httpStatus(t, response, data, http.StatusCreated)
			content, err := filesystem.ReadFile("/new.txt")
			if err != nil || string(content) != "first" {
				t.Fatalf("content after create = %q, %v", content, err)
			}

			response, data = httpDo(t, http.MethodPut, server.URL+"/new.txt", strings.NewReader("second"), nil)
			httpStatus(t, response, data, http.StatusNoContent)
			content, err = filesystem.ReadFile("/new.txt")
			if err != nil || string(content) != "second" {
				t.Fatalf("content after replace = %q, %v", content, err)
			}

			if err := filesystem.MkdirAll("/dir", 0o755); err != nil {
				t.Fatal(err)
			}
			response, data = httpDo(t, http.MethodPut, server.URL+"/dir", strings.NewReader("x"), nil)
			httpStatus(t, response, data, http.StatusConflict)
		})
	}
}

func TestHTTPPutConditional(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/file.txt", []byte("original"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem)
			response, _ := httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, nil)
			current := response.Header.Get("ETag")
			stale := `"sha256:0000000000000000000000000000000000000000000000000000000000000000"`

			// If-None-Match: * — 目标已存在。
			response, data := httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("x"), map[string]string{"If-None-Match": "*"})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			// If-None-Match: * — 目标不存在。
			response, data = httpDo(t, http.MethodPut, server.URL+"/fresh.txt", strings.NewReader("x"), map[string]string{"If-None-Match": "*"})
			httpStatus(t, response, data, http.StatusCreated)
			// If-None-Match 命中当前内容。
			response, _ = httpDo(t, http.MethodGet, server.URL+"/fresh.txt", nil, nil)
			fresh := response.Header.Get("ETag")
			response, data = httpDo(t, http.MethodPut, server.URL+"/fresh.txt", strings.NewReader("y"), map[string]string{"If-None-Match": fresh})
			httpStatus(t, response, data, http.StatusPreconditionFailed)

			// If-Match 命中当前内容。
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("updated"), map[string]string{"If-Match": current})
			httpStatus(t, response, data, http.StatusNoContent)
			content, err := filesystem.ReadFile("/file.txt")
			if err != nil || string(content) != "updated" {
				t.Fatalf("content after If-Match write = %q, %v", content, err)
			}
			// If-Match 过期（旧 ETag）。
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("z"), map[string]string{"If-Match": current})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			content, err = filesystem.ReadFile("/file.txt")
			if err != nil || string(content) != "updated" {
				t.Fatalf("content after stale If-Match = %q, %v", content, err)
			}
			// If-Match: * — 目标不存在。
			response, data = httpDo(t, http.MethodPut, server.URL+"/absent.txt", strings.NewReader("z"), map[string]string{"If-Match": "*"})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			// If-Match 列表含当前内容。
			response, _ = httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, nil)
			latest := response.Header.Get("ETag")
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("list"), map[string]string{"If-Match": stale + ", " + latest})
			httpStatus(t, response, data, http.StatusNoContent)

			// X-FS-Expected-Hash：格式错误 400，过期 412。
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("x"), map[string]string{ExpectedHashHeader: "sha256:xyz"})
			httpStatus(t, response, data, http.StatusBadRequest)
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("x"), map[string]string{ExpectedHashHeader: strings.Trim(latest, `"`)})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			// 目标不存在 + 期望哈希：412。
			response, data = httpDo(t, http.MethodPut, server.URL+"/absent.txt", strings.NewReader("x"), map[string]string{ExpectedHashHeader: strings.Trim(latest, `"`)})
			httpStatus(t, response, data, http.StatusPreconditionFailed)

			// 两个条件同时出现：400。
			response, data = httpDo(t, http.MethodPut, server.URL+"/file.txt", strings.NewReader("x"), map[string]string{"If-Match": latest, "If-None-Match": "*"})
			httpStatus(t, response, data, http.StatusBadRequest)
		})
	}
}

func TestHTTPPutUploadLimit(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			server := newHTTPTestServer(t, filesystem, WithMaxUploadBytes(4))

			response, data := httpDo(t, http.MethodPut, server.URL+"/big.bin", strings.NewReader("123456"), nil)
			httpStatus(t, response, data, http.StatusRequestEntityTooLarge)
			if _, err := filesystem.Stat("/big.bin"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("oversized upload was published: %v", err)
			}
		})
	}
}

func TestHTTPDeleteMkcolRename(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/dir/a.txt", []byte("a"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem)

			response, data := httpDo(t, methodMkcol, server.URL+"/made", nil, nil)
			httpStatus(t, response, data, http.StatusCreated)
			response, data = httpDo(t, methodMkcol, server.URL+"/made", nil, nil)
			httpStatus(t, response, data, http.StatusConflict)
			// POST 与 MKCOL 同义（平台前端用 POST 建目录）。
			response, data = httpDo(t, http.MethodPost, server.URL+"/posted/nested", nil, nil)
			httpStatus(t, response, data, http.StatusCreated)
			if info, err := filesystem.Stat("/posted/nested"); err != nil || !info.IsDir() {
				t.Fatalf("POST mkdir = %v, %v", info, err)
			}
			response, data = httpDo(t, http.MethodPost, server.URL+"/posted/nested", nil, nil)
			httpStatus(t, response, data, http.StatusConflict)

			response, data = httpDo(t, http.MethodPatch, server.URL+"/dir/a.txt", strings.NewReader(`{"action":"rename","to":"/dir/b.txt"}`), nil)
			httpStatus(t, response, data, http.StatusOK)
			if _, err := filesystem.Stat("/dir/a.txt"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("source after rename = %v", err)
			}
			content, err := filesystem.ReadFile("/dir/b.txt")
			if err != nil || string(content) != "a" {
				t.Fatalf("renamed content = %q, %v", content, err)
			}

			response, data = httpDo(t, http.MethodPatch, server.URL+"/dir/b.txt", strings.NewReader(`{"action":"rename","to":"/made"}`), nil)
			httpStatus(t, response, data, http.StatusConflict)
			response, data = httpDo(t, http.MethodPatch, server.URL+"/missing.txt", strings.NewReader(`{"action":"rename","to":"/x.txt"}`), nil)
			httpStatus(t, response, data, http.StatusNotFound)
			response, data = httpDo(t, http.MethodPatch, server.URL+"/dir/b.txt", strings.NewReader(`{"action":"copy","to":"/x.txt"}`), nil)
			httpStatus(t, response, data, http.StatusBadRequest)
			response, data = httpDo(t, http.MethodPatch, server.URL+"/dir/b.txt", strings.NewReader(`{"action":"rename","to":"/../escape"}`), nil)
			httpStatus(t, response, data, http.StatusBadRequest)

			response, data = httpDo(t, http.MethodDelete, server.URL+"/dir", nil, nil)
			httpStatus(t, response, data, http.StatusNoContent)
			if _, err := filesystem.Stat("/dir"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("directory after delete = %v", err)
			}
			response, data = httpDo(t, http.MethodDelete, server.URL+"/dir", nil, nil)
			httpStatus(t, response, data, http.StatusNotFound)
		})
	}
}

func TestHTTPReadOnlyAndOptions(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			server := newHTTPTestServer(t, filesystem, WithReadOnly(), WithCacheControl("no-store"))

			response, data := httpDo(t, http.MethodOptions, server.URL+"/", nil, nil)
			httpStatus(t, response, data, http.StatusNoContent)
			if got := response.Header.Get("Allow"); got != "GET, HEAD, OPTIONS" {
				t.Fatalf("Allow = %q", got)
			}
			for _, method := range []string{http.MethodPut, http.MethodDelete, methodMkcol, http.MethodPatch} {
				response, data = httpDo(t, method, server.URL+"/x", strings.NewReader(""), nil)
				httpStatus(t, response, data, http.StatusMethodNotAllowed)
			}
			response, data = httpDo(t, http.MethodPost, server.URL+"/x", strings.NewReader(""), nil)
			httpStatus(t, response, data, http.StatusMethodNotAllowed)
			if got := response.Header.Get("Allow"); got != "GET, HEAD, OPTIONS" {
				t.Fatalf("read-only Allow = %q", got)
			}

			if err := filesystem.WriteFile("/file.txt", []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
			response, _ = httpDo(t, http.MethodGet, server.URL+"/file.txt", nil, nil)
			if got := response.Header.Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q", got)
			}
		})
	}
}

type stubSearcher struct {
	calls []string
}

func (s *stubSearcher) Search(_ context.Context, path, glob, pattern string, limit, depth int, ignoreCase bool) ([]SearchMatch, error) {
	s.calls = append(s.calls, fmt.Sprintf("%s|%s|%s|%d|%d|%t", path, glob, pattern, limit, depth, ignoreCase))
	return []SearchMatch{{Path: "a.txt", Size: 3, LineNum: 2, Line: "needle", Column: 1}}, nil
}

func TestHTTPSearch(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)

			server := newHTTPTestServer(t, filesystem)
			response, data := httpDo(t, http.MethodGet, server.URL+"/?glob=**/*.go", nil, nil)
			httpStatus(t, response, data, http.StatusNotImplemented)

			searcher := &stubSearcher{}
			server = newHTTPTestServer(t, filesystem, WithSearcher(searcher))
			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?glob=**/*.go&pattern=needle&limit=5&depth=3&ignore_case=true", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			var matches []SearchMatch
			if err := json.Unmarshal(data, &matches); err != nil {
				t.Fatal(err)
			}
			if len(matches) != 1 || matches[0].Path != "a.txt" || matches[0].LineNum != 2 {
				t.Fatalf("matches = %+v", matches)
			}
			if len(searcher.calls) != 1 || searcher.calls[0] != "/dir|**/*.go|needle|5|3|true" {
				t.Fatalf("searcher calls = %v", searcher.calls)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?glob=*&limit=-1", nil, nil)
			httpStatus(t, response, data, http.StatusBadRequest)
			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?glob=*&depth=x", nil, nil)
			httpStatus(t, response, data, http.StatusBadRequest)

			// 只带 pattern 也走搜索（不带 glob 即不过滤文件名）。
			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?pattern=needle", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if len(searcher.calls) != 2 || searcher.calls[1] != "/dir||needle|0|0|false" {
				t.Fatalf("pattern-only search calls = %v", searcher.calls)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/dir?pattern=needle&limit=1001", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if len(searcher.calls) != 3 || searcher.calls[2] != "/dir||needle|1000|0|false" {
				t.Fatalf("capped search calls = %v", searcher.calls)
			}
		})
	}
}

func TestHTTPWeakETagAboveHashLimit(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/big.bin", []byte("0123456789"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem, WithHashLimit(4))

			response, data := httpDo(t, http.MethodGet, server.URL+"/big.bin", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			etag := response.Header.Get("ETag")
			if !strings.HasPrefix(etag, `W/"`) {
				t.Fatalf("ETag = %q, want weak validator", etag)
			}
			// 弱校验器不能用于条件写。
			response, data = httpDo(t, http.MethodPut, server.URL+"/big.bin", strings.NewReader("x"), map[string]string{"If-Match": etag})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			response, data = httpDo(t, http.MethodPut, server.URL+"/big.bin", strings.NewReader("x"), map[string]string{"If-None-Match": etag})
			httpStatus(t, response, data, http.StatusPreconditionFailed)
			content, err := filesystem.ReadFile("/big.bin")
			if err != nil || string(content) != "0123456789" {
				t.Fatalf("content after rejected conditional write = %q, %v", content, err)
			}
		})
	}
}

func TestHTTPPutClientDisconnectDoesNotPublish(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			server := newHTTPTestServer(t, filesystem)

			reader, writer := io.Pipe()
			ctx, cancel := context.WithCancel(context.Background())
			request, err := http.NewRequestWithContext(ctx, http.MethodPut, server.URL+"/stream.bin", reader)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				_, _ = writer.Write([]byte("partial"))
				time.Sleep(50 * time.Millisecond)
				cancel()
				_ = writer.Close()
			}()
			if _, err := http.DefaultClient.Do(request); err == nil {
				t.Fatal("cancelled upload reported success")
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, statErr := filesystem.Stat("/stream.bin")
				if errors.Is(statErr, ErrNotExist) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("disconnected upload was published: %v", statErr)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// TestHTTPDirMarker 每个 GET/HEAD 都带 X-UFS-Dir：HEAD 客户端据此区分目录与
// 文件（不看 Content-Type），304 复核响应同样带标记。
func TestHTTPDirMarker(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			if err := filesystem.WriteFile("/dir/a.txt", []byte("a"), 0o644); err != nil {
				t.Fatal(err)
			}
			server := newHTTPTestServer(t, filesystem, WithSearcher(&stubSearcher{}))

			response, _ := httpDo(t, http.MethodGet, server.URL+"/dir/a.txt", nil, nil)
			if got := response.Header.Get(DirHeader); got != "false" {
				t.Fatalf("file GET marker = %q", got)
			}
			etag := response.Header.Get("ETag")
			response, _ = httpDo(t, http.MethodHead, server.URL+"/dir/a.txt", nil, nil)
			if got := response.Header.Get(DirHeader); got != "false" {
				t.Fatalf("file HEAD marker = %q", got)
			}
			response, _ = httpDo(t, http.MethodGet, server.URL+"/dir/a.txt", nil, map[string]string{"If-None-Match": etag})
			if response.StatusCode != http.StatusNotModified || response.Header.Get(DirHeader) != "false" {
				t.Fatalf("304 marker = %q (status %d)", response.Header.Get(DirHeader), response.StatusCode)
			}

			response, data := httpDo(t, http.MethodGet, server.URL+"/dir", nil, nil)
			if got := response.Header.Get(DirHeader); got != "true" {
				t.Fatalf("dir GET marker = %q", got)
			}
			response, data = httpDo(t, http.MethodHead, server.URL+"/dir", nil, nil)
			if got := response.Header.Get(DirHeader); got != "true" || len(data) != 0 {
				t.Fatalf("dir HEAD marker = %q body = %q", got, data)
			}
			if got := response.Header.Get("Content-Length"); got == "" || got == "0" {
				t.Fatalf("dir HEAD Content-Length = %q, want the listing length", got)
			}

			// 搜索响应不是目录列表，不带标记。
			response, _ = httpDo(t, http.MethodGet, server.URL+"/dir?glob=*", nil, nil)
			if got := response.Header.Get(DirHeader); got != "" {
				t.Fatalf("search marker = %q, want none", got)
			}
		})
	}
}

// TestHTTPListingFields 列表项带 mime、git 仓库标记与分支；隐藏条目不出现。
func TestHTTPListingFields(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			files := map[string]string{
				"/dir/a.txt":             "a",
				"/dir/.hidden":           "h",
				"/repo/.git/HEAD":        "ref: refs/heads/feature/x\n",
				"/det/.git/HEAD":         "0123456789abcdef0123456789abcdef01234567\n",
				"/wt/.git":               "gitdir: /elsewhere\n",
				"/plain/notes/readme.md": "# notes\n",
			}
			for name, content := range files {
				if err := filesystem.WriteFile(name, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			server := newHTTPTestServer(t, filesystem, WithMaxDepth(2))

			response, data := httpDo(t, http.MethodGet, server.URL+"/?depth=2", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			var entry ItemEntry
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			items := map[string]ItemEntry{}
			for _, item := range entry.Items {
				items[item.Name] = item
			}
			if _, ok := items[".hidden"]; ok {
				t.Error("hidden entries must not be listed")
			}
			if repo := items["repo"]; !repo.IsRepo || repo.Branch != "feature/x" {
				t.Errorf("repo = %+v, want is_repo with branch feature/x", repo)
			}
			if det := items["det"]; !det.IsRepo || det.Branch != "" {
				t.Errorf("detached = %+v, want is_repo without branch", det)
			}
			if wt := items["wt"]; wt.IsRepo {
				t.Errorf(".git file must not be a repository: %+v", wt)
			}
			if plain := items["plain"]; plain.IsRepo || len(plain.Items) != 1 {
				t.Errorf("plain = %+v, want a plain dir with one child at depth 2", plain)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/dir", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			entry = ItemEntry{}
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			if len(entry.Items) != 1 || entry.Items[0].Name != "a.txt" || entry.Items[0].Mime == "" {
				t.Fatalf("dir listing = %+v, want a.txt with a mime type and no hidden entry", entry)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/repo", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			entry = ItemEntry{}
			if err := json.Unmarshal(data, &entry); err != nil {
				t.Fatal(err)
			}
			if !entry.IsRepo || entry.Branch != "feature/x" {
				t.Fatalf("repo root entry = %+v", entry)
			}
		})
	}
}

// TestHTTPSearchWithFSearcher HTTP 层与 NewSearcher 端到端：depth 透传，
// 缺失的搜索根返回 404。
func TestHTTPSearchWithFSearcher(t *testing.T) {
	for _, backend := range testBackends(t) {
		t.Run(backend.name, func(t *testing.T) {
			filesystem := backend.open(t)
			for name, content := range map[string]string{
				"/src/a.go":      "package a\n\nfunc A() {}\n",
				"/src/b.go":      "package b\n\nfunc B() {}\n",
				"/src/deep/c.go": "package c\n\nfunc C() {}\n",
			} {
				if err := filesystem.WriteFile(name, []byte(content), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			server := newHTTPTestServer(t, filesystem, WithSearcher(NewSearcher(filesystem)))

			response, data := httpDo(t, http.MethodGet, server.URL+"/src?glob=**/*.go", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			var matches []SearchMatch
			if err := json.Unmarshal(data, &matches); err != nil {
				t.Fatal(err)
			}
			if len(matches) != 3 {
				t.Fatalf("glob matches = %v", searchPaths(matches))
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/src?glob=**/*.go&depth=1", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			matches = nil
			if err := json.Unmarshal(data, &matches); err != nil {
				t.Fatal(err)
			}
			if len(matches) != 2 {
				t.Fatalf("depth 1 matches = %v, want only root files", searchPaths(matches))
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/src?glob=**/*.go&pattern=func%20B", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			matches = nil
			if err := json.Unmarshal(data, &matches); err != nil {
				t.Fatal(err)
			}
			if len(matches) != 1 || matches[0].Path != "b.go" || matches[0].LineNum != 3 {
				t.Fatalf("grep matches = %+v", matches)
			}

			// 只带 pattern 也走搜索（不带 glob 即不过滤文件名）。
			response, data = httpDo(t, http.MethodGet, server.URL+"/src?pattern=func%20B", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			matches = nil
			if err := json.Unmarshal(data, &matches); err != nil {
				t.Fatal(err)
			}
			if len(matches) != 1 || matches[0].Path != "b.go" || matches[0].LineNum != 3 {
				t.Fatalf("pattern-only matches = %+v", matches)
			}

			// 非法正则是 400（不是 500）；无命中是 []（不是 null）。
			response, data = httpDo(t, http.MethodGet, server.URL+"/src?glob=**/*.go&pattern=%5Bunclosed", nil, nil)
			httpStatus(t, response, data, http.StatusBadRequest)
			response, data = httpDo(t, http.MethodGet, server.URL+"/src?glob=**/*.go&pattern=no-such-content", nil, nil)
			httpStatus(t, response, data, http.StatusOK)
			if strings.TrimSpace(string(data)) != "[]" {
				t.Fatalf("no-hit body = %s, want []", data)
			}

			response, data = httpDo(t, http.MethodGet, server.URL+"/missing?glob=*", nil, nil)
			httpStatus(t, response, data, http.StatusNotFound)
		})
	}
}
