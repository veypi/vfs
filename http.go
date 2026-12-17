package vfs

// http.go 提供标准库 http.Handler 的文件 API：GET/HEAD（Range、ETag、条件请求）、
// PUT（流式上传与条件写）、DELETE、MKCOL、PATCH（rename）与可选搜索（GET 带
// glob 或 pattern 查询参数即搜索，否则是目录列表/文件内容）。
// 它不含认证、业务路径权限、SPA 或 UI 缓存策略——这些由调用方在外层组合。
// 多用户场景由调用方给每个请求提供带规则的 FS 实例，本 handler 不推导用户。

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
)

const (
	defaultHTTPMaxDepth  = 1
	defaultHTTPHashLimit = 4 << 20
	maxHTTPSearchLimit   = 1000
	// methodMkcol 是 WebDAV 的 MKCOL（标准库没有常量）。
	methodMkcol = "MKCOL"
)

// ExpectedHashHeader 是可选的内容哈希写条件（sha256:<64 位小写 hex>），
// 与 HTTP 缓存 ETag 无关：expectedHash 由读取方按所读内容计算。
const ExpectedHashHeader = "X-FS-Expected-Hash"

// DirHeader 在每个 GET/HEAD 响应上标明目标是目录（"true"）还是文件（"false"），
// 让 HEAD 客户端不必从 Content-Type 猜测（.json 文件同样可能是目录列表）。
// 它在 304 响应上同样存在：HEAD 复核会把它并入缓存条目。
const DirHeader = "X-UFS-Dir"

// SearchMatch 是一次搜索命中。pattern 为空（仅 glob）时 LineNum/Line/Column 为零值。
type SearchMatch struct {
	Path    string `json:"path"`
	IsDir   bool   `json:"is_dir"`
	Size    int64  `json:"size"`
	ModTime int64  `json:"mod_time"`
	LineNum int    `json:"line_num,omitempty"`
	Line    string `json:"line,omitempty"`
	Column  int    `json:"column,omitempty"`
}

// Searcher 是显式注入的可选搜索能力；vfs.FS 不含搜索。
//
// glob 是相对搜索根的路径过滤（** 跨段，* 与 ? 不跨段），pattern 非空时对
// glob 命中的文件逐行做 RE2 匹配。depth ≤ 0 取默认深度护栏，limit ≤ 0 取 100。
// NewSearcher 提供基于 FS 的实现。
type Searcher interface {
	Search(ctx context.Context, path, glob, pattern string, limit, depth int, ignoreCase bool) ([]SearchMatch, error)
}

// ItemEntry 是 JSON 目录列表项；目录的 Items 是子项。以 "." 开头的条目不出现在
// 列表里（隐藏项），但目录的 git 仓库标记仍会探测其 .git。
type ItemEntry struct {
	Name    string      `json:"name"`
	Dir     bool        `json:"dir"`
	Size    int64       `json:"size"`
	Mime    string      `json:"mime"`
	ModTime int64       `json:"mod_time"`
	IsRepo  bool        `json:"is_repo"`
	Branch  string      `json:"branch,omitempty"`
	Items   []ItemEntry `json:"items,omitempty"`
}

type httpOptions struct {
	readOnly       bool
	maxDepth       int
	maxUploadBytes int64
	hashLimit      int64
	cacheControl   string
	searcher       Searcher
}

// HTTPOption 配置 NewHTTPHandler。
type HTTPOption func(*httpOptions)

// WithReadOnly 让写方法（PUT/DELETE/MKCOL/PATCH）一律返回 405。
func WithReadOnly() HTTPOption {
	return func(o *httpOptions) { o.readOnly = true }
}

// WithMaxDepth 设置目录列表的最大深度（默认 1）。
func WithMaxDepth(depth int) HTTPOption {
	return func(o *httpOptions) {
		if depth > 0 {
			o.maxDepth = depth
		}
	}
}

// WithMaxUploadBytes 限制单次 PUT 的请求体大小（0 = 不限制）。
func WithMaxUploadBytes(n int64) HTTPOption {
	return func(o *httpOptions) { o.maxUploadBytes = n }
}

// WithHashLimit 设置使用内容哈希 ETag 的最大文件尺寸（默认 4 MiB）。
// 更大的文件退化为弱校验器（size + modtime），不能用于 If-Match。
func WithHashLimit(n int64) HTTPOption {
	return func(o *httpOptions) { o.hashLimit = n }
}

// WithCacheControl 设置 GET/HEAD 响应的 Cache-Control。
func WithCacheControl(value string) HTTPOption {
	return func(o *httpOptions) { o.cacheControl = value }
}

// WithSearcher 启用搜索：GET 带 glob 或 pattern 查询参数即走搜索（只带 pattern
// 时不过滤文件名，对搜索根下所有文件逐行匹配）。
func WithSearcher(searcher Searcher) HTTPOption {
	return func(o *httpOptions) { o.searcher = searcher }
}

// NewHTTPHandler 返回服务 filesystem 的标准 http.Handler。
//
// 请求路径就是文件系统内的绝对虚拟路径（挂载前缀由调用方的路由剥掉）。
// 路径不做静默归一：含 ".."、"."、空段或反斜杠的路径直接 400。
//
// 写条件：
//   - If-None-Match: * → 目标必须不存在（否则 412）
//   - If-None-Match: "<etag>" → 当前内容命中任一 ETag 则 412
//   - If-Match: * 或 "<etag>" → 发布时当前内容必须仍匹配（否则 412）
//   - X-FS-Expected-Hash: sha256:… → 发布时当前内容哈希必须匹配（否则 412）
//
// If-Match / If-None-Match 的 ETag 列表只对内容哈希 ETag（尺寸不超过 hash
// limit 的文件）可判定；超出时返回 412，不会退化成弱比较。
func NewHTTPHandler(filesystem FS, opts ...HTTPOption) http.Handler {
	options := httpOptions{maxDepth: defaultHTTPMaxDepth, hashLimit: defaultHTTPHashLimit}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	return &httpHandler{fs: filesystem, options: options}
}

type httpHandler struct {
	fs      FS
	options httpOptions
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path
	if name == "" {
		name = "/"
	}
	if name != "/" {
		name = strings.TrimSuffix(name, "/")
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		h.read(w, r, name)
	case http.MethodPut:
		h.put(w, r, name)
	case http.MethodDelete:
		h.remove(w, r, name)
	case http.MethodPost, methodMkcol:
		h.mkcol(w, r, name)
	case http.MethodPatch:
		h.rename(w, r, name)
	case http.MethodOptions:
		w.Header().Set("Allow", h.allow())
		w.WriteHeader(http.StatusNoContent)
	default:
		h.methodNotAllowed(w)
	}
}

func (h *httpHandler) allow() string {
	if h.options.readOnly {
		return "GET, HEAD, OPTIONS"
	}
	return "GET, HEAD, PUT, DELETE, POST, MKCOL, PATCH, OPTIONS"
}

func (h *httpHandler) methodNotAllowed(w http.ResponseWriter) {
	w.Header().Set("Allow", h.allow())
	writeHTTPError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func (h *httpHandler) read(w http.ResponseWriter, r *http.Request, name string) {
	if query := r.URL.Query(); query.Has("glob") || query.Has("pattern") {
		h.search(w, r, name)
		return
	}
	info, err := h.fs.Stat(name)
	if err != nil {
		writeHTTPFSError(w, err)
		return
	}
	if info.IsDir() {
		w.Header().Set(DirHeader, "true")
		h.list(w, r, name, info)
		return
	}
	handle, err := h.fs.OpenContext(r.Context(), name)
	if err != nil {
		writeHTTPFSError(w, err)
		return
	}
	defer handle.Close()
	info, err = handle.Stat()
	if err != nil {
		writeHTTPFSError(w, err)
		return
	}
	w.Header().Set(DirHeader, "false")
	w.Header().Set("ETag", h.etag(handle, info))
	if h.options.cacheControl != "" {
		w.Header().Set("Cache-Control", h.options.cacheControl)
	}
	// ServeContent 负责 Range、If-None-Match / If-Modified-Since、Content-Type
	// 与 HEAD；读句柄绑定请求 ctx，客户端断开即中断传输。
	http.ServeContent(w, r, info.Name(), info.ModTime(), handle)
}

// etag 返回文件的缓存校验器：尺寸不超过 hash limit 的常规文件用内容哈希
// （强校验器，可直接用于 If-Match），更大的文件退化为弱校验器。
func (h *httpHandler) etag(handle File, info fs.FileInfo) string {
	if info.Mode().IsRegular() && info.Size() <= h.options.hashLimit {
		if sum, err := hashOpenFile(handle); err == nil {
			return `"` + sum + `"`
		}
	}
	return fmt.Sprintf(`W/"%d-%d"`, info.Size(), info.ModTime().UnixNano())
}

func (h *httpHandler) contentHash(ctx context.Context, name string) (string, error) {
	handle, err := h.fs.OpenContext(ctx, name)
	if err != nil {
		return "", err
	}
	defer handle.Close()
	return hashOpenFile(handle)
}

// hashOpenFile hashes one opened snapshot and always rewinds it for ServeContent.
func hashOpenFile(handle File) (sum string, err error) {
	if _, err := handle.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	defer func() {
		_, seekErr := handle.Seek(0, io.SeekStart)
		if err == nil && seekErr != nil {
			sum = ""
			err = seekErr
		}
	}()
	hash := sha256.New()
	if _, err := io.Copy(hash, handle); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func (h *httpHandler) list(w http.ResponseWriter, r *http.Request, name string, info fs.FileInfo) {
	depth := 1
	if raw := r.URL.Query().Get("depth"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 {
			writeHTTPError(w, http.StatusBadRequest, "invalid depth")
			return
		}
		depth = value
	}
	if depth > h.options.maxDepth {
		depth = h.options.maxDepth
	}
	entry, err := h.itemTree(name, info, depth)
	if err != nil {
		writeHTTPFSError(w, err)
		return
	}
	writeHTTPJSON(w, r, http.StatusOK, entry)
}

func (h *httpHandler) itemTree(name string, info fs.FileInfo, depth int) (*ItemEntry, error) {
	entry := &ItemEntry{Name: path.Base(name), Dir: true, Size: info.Size(), ModTime: info.ModTime().Unix()}
	entry.IsRepo, entry.Branch = h.gitRepoInfo(name)
	entries, err := h.fs.ReadDir(name)
	if err != nil {
		return nil, err
	}
	entry.Items = make([]ItemEntry, 0, len(entries))
	for _, child := range entries {
		childName := child.Name()
		if strings.HasPrefix(childName, ".") {
			continue
		}
		childPath := path.Join(name, childName)
		item := ItemEntry{Name: childName, Dir: child.IsDir()}
		if childInfo, err := child.Info(); err == nil {
			item.Size = childInfo.Size()
			item.ModTime = childInfo.ModTime().Unix()
			if item.Dir {
				item.IsRepo, item.Branch = h.gitRepoInfo(childPath)
			} else {
				item.Mime = mime.TypeByExtension(path.Ext(childName))
			}
		}
		if item.Dir && depth > 1 {
			if subInfo, err := h.fs.Stat(childPath); err == nil {
				if sub, err := h.itemTree(childPath, subInfo, depth-1); err == nil {
					item.Items = sub.Items
				}
			}
		}
		entry.Items = append(entry.Items, item)
	}
	return entry, nil
}

// gitRepoInfo 报告 name 是否为 git 仓库根（.git 是目录），是则解析 .git/HEAD
// 给出当前分支（"ref: refs/heads/<name>"；detached HEAD 或读取失败时分支为空）。
func (h *httpHandler) gitRepoInfo(name string) (bool, string) {
	gitDir := path.Join(name, ".git")
	info, err := h.fs.Stat(gitDir)
	if err != nil || !info.IsDir() {
		return false, ""
	}
	data, err := h.fs.ReadFile(path.Join(gitDir, "HEAD"))
	if err != nil {
		return true, ""
	}
	line := strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
	const prefix = "ref: refs/heads/"
	if !strings.HasPrefix(line, prefix) {
		return true, ""
	}
	return true, strings.TrimPrefix(line, prefix)
}

func (h *httpHandler) search(w http.ResponseWriter, r *http.Request, name string) {
	if h.options.searcher == nil {
		writeHTTPError(w, http.StatusNotImplemented, "search is not configured")
		return
	}
	query := r.URL.Query()
	limit, depth := 0, 0
	for _, param := range []struct {
		key   string
		value *int
	}{{"limit", &limit}, {"depth", &depth}} {
		if raw := query.Get(param.key); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 0 {
				writeHTTPError(w, http.StatusBadRequest, "invalid "+param.key)
				return
			}
			*param.value = value
		}
	}
	if limit > maxHTTPSearchLimit {
		limit = maxHTTPSearchLimit
	}
	results, err := h.options.searcher.Search(r.Context(), name, query.Get("glob"), query.Get("pattern"), limit, depth, query.Get("ignore_case") == "true")
	if err != nil {
		writeHTTPFSError(w, err)
		return
	}
	writeHTTPJSON(w, r, http.StatusOK, results)
}

func (h *httpHandler) put(w http.ResponseWriter, r *http.Request, name string) {
	if h.options.readOnly {
		h.methodNotAllowed(w)
		return
	}
	if info, err := h.fs.Stat(name); err == nil && info.IsDir() {
		writeHTTPError(w, http.StatusConflict, "target is a directory")
		return
	}
	options := WriteOptions{Perm: 0o644}
	ifMatch := strings.TrimSpace(r.Header.Get("If-Match"))
	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
	expected := strings.TrimSpace(r.Header.Get(ExpectedHashHeader))
	if ifMatch != "" && ifNoneMatch != "" {
		writeHTTPError(w, http.StatusBadRequest, "If-Match and If-None-Match are mutually exclusive")
		return
	}
	switch {
	case ifNoneMatch == "*":
		options.Exclusive = true
	case ifNoneMatch != "":
		hash, exists, err := h.currentHash(r.Context(), name)
		switch {
		case err != nil && !errors.Is(err, ErrNotExist):
			writeHTTPFSError(w, err)
			return
		case err == nil && (!exists || etagListContains(ifNoneMatch, hash)):
			// !exists = 超出 hash limit，无法判定，按不满足处理。
			writeHTTPError(w, http.StatusPreconditionFailed, "If-None-Match cannot be satisfied")
			return
		}
		options.UnexpectedHashes = contentHashETags(ifNoneMatch)
	case ifMatch != "":
		hash, exists, err := h.currentHash(r.Context(), name)
		if err != nil && !errors.Is(err, ErrNotExist) {
			writeHTTPFSError(w, err)
			return
		}
		if err != nil || !exists || (ifMatch != "*" && !etagListContains(ifMatch, hash)) {
			writeHTTPError(w, http.StatusPreconditionFailed, "If-Match does not match the current content")
			return
		}
		options.ExpectedHash = hash
	case expected != "":
		if !validSHA256(expected) {
			writeHTTPError(w, http.StatusBadRequest, "expected content hash must be sha256:<64 lowercase hex>")
			return
		}
		options.ExpectedHash = expected
	}

	_, statErr := h.fs.Stat(name)
	created := errors.Is(statErr, ErrNotExist)
	handle, err := h.fs.CreateContext(r.Context(), name, options)
	if err != nil {
		writeHTTPWriteError(w, err, options)
		return
	}
	var body io.Reader = r.Body
	if h.options.maxUploadBytes > 0 {
		body = http.MaxBytesReader(w, r.Body, h.options.maxUploadBytes)
	}
	if _, err := io.Copy(handle, body); err != nil {
		_ = handle.Abort()
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeHTTPError(w, http.StatusRequestEntityTooLarge, "upload exceeds the size limit")
		case r.Context().Err() != nil:
			// 客户端已断开：暂存内容已丢弃，不需要响应。
		default:
			writeHTTPFSError(w, err)
		}
		return
	}
	if err := handle.Close(); err != nil {
		writeHTTPWriteError(w, err, options)
		return
	}
	if created {
		w.WriteHeader(http.StatusCreated)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// currentHash 返回目标当前内容的哈希。exists 为 false 表示无法用内容哈希判定
// （目标不存在或超出 hash limit），由调用方按条件语义处理。
func (h *httpHandler) currentHash(ctx context.Context, name string) (hash string, exists bool, err error) {
	info, err := h.fs.Stat(name)
	if err != nil {
		return "", false, err
	}
	if !info.Mode().IsRegular() || info.Size() > h.options.hashLimit {
		return "", false, nil
	}
	hash, err = h.contentHash(ctx, name)
	if err != nil {
		return "", false, err
	}
	return hash, true, nil
}

func (h *httpHandler) remove(w http.ResponseWriter, r *http.Request, name string) {
	if h.options.readOnly {
		h.methodNotAllowed(w)
		return
	}
	if _, err := h.fs.Stat(name); err != nil {
		writeHTTPFSError(w, err)
		return
	}
	if err := h.fs.RemoveAll(name); err != nil {
		writeHTTPFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpHandler) mkcol(w http.ResponseWriter, r *http.Request, name string) {
	if h.options.readOnly {
		h.methodNotAllowed(w)
		return
	}
	if _, err := h.fs.Stat(name); err == nil {
		writeHTTPError(w, http.StatusConflict, "path already exists")
		return
	} else if !errors.Is(err, ErrNotExist) {
		writeHTTPFSError(w, err)
		return
	}
	if err := h.fs.MkdirAll(name, 0o755); err != nil {
		writeHTTPFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (h *httpHandler) rename(w http.ResponseWriter, r *http.Request, name string) {
	if h.options.readOnly {
		h.methodNotAllowed(w)
		return
	}
	var request struct {
		Action string `json:"action"`
		To     string `json:"to"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&request); err != nil {
		writeHTTPError(w, http.StatusBadRequest, "invalid rename request")
		return
	}
	if request.Action != "rename" || request.To == "" {
		writeHTTPError(w, http.StatusBadRequest, "rename requires action=rename and to")
		return
	}
	to := request.To
	if to != "/" {
		to = strings.TrimSuffix(to, "/")
	}
	if _, err := h.fs.Stat(name); err != nil {
		writeHTTPFSError(w, err)
		return
	}
	if _, err := h.fs.Stat(to); err == nil {
		writeHTTPError(w, http.StatusConflict, "destination already exists")
		return
	} else if !errors.Is(err, ErrNotExist) {
		writeHTTPFSError(w, err)
		return
	}
	if err := h.fs.Rename(name, to); err != nil {
		writeHTTPFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// etagListContains 报告 header（逗号分隔的 ETag 列表）是否包含内容哈希 hash。
func etagListContains(header, hash string) bool {
	quoted := `"` + hash + `"`
	for _, token := range strings.Split(header, ",") {
		token = strings.TrimSpace(token)
		token = strings.TrimPrefix(token, "W/")
		if token == quoted || token == hash {
			return true
		}
	}
	return false
}

func contentHashETags(header string) []string {
	var hashes []string
	for _, token := range strings.Split(header, ",") {
		token = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(token), "W/"))
		if len(token) >= 2 && token[0] == '"' && token[len(token)-1] == '"' {
			token = token[1 : len(token)-1]
		}
		if validSHA256(token) {
			hashes = append(hashes, token)
		}
	}
	return hashes
}

func writeHTTPJSON(w http.ResponseWriter, r *http.Request, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		writeHTTPError(w, http.StatusInternalServerError, "encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func writeHTTPError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": status, "message": message})
}

// writeHTTPWriteError 把暂存写句柄的错误映射成状态码：带写条件的失败是 412，
// 其余冲突是 409。
func writeHTTPWriteError(w http.ResponseWriter, err error, options WriteOptions) {
	conditional := options.Exclusive || options.ExpectedHash != "" || len(options.UnexpectedHashes) != 0
	switch {
	case conditional && (errors.Is(err, ErrConflict) || errors.Is(err, ErrNotExist) || errors.Is(err, ErrExist)):
		writeHTTPError(w, http.StatusPreconditionFailed, "write precondition failed")
	case errors.Is(err, ErrExist), errors.Is(err, ErrConflict), errors.Is(err, ErrLeaseLost),
		errors.Is(err, ErrIsDir), errors.Is(err, ErrNotDir), errors.Is(err, ErrNotEmpty):
		writeHTTPError(w, http.StatusConflict, err.Error())
	case errors.Is(err, fs.ErrPermission):
		writeHTTPError(w, http.StatusForbidden, "permission denied")
	case errors.Is(err, ErrInvalid):
		writeHTTPError(w, http.StatusBadRequest, err.Error())
	default:
		writeHTTPFSError(w, err)
	}
}

func writeHTTPFSError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		// 客户端已断开，不需要响应。
	case errors.Is(err, context.DeadlineExceeded):
		writeHTTPError(w, http.StatusGatewayTimeout, "request timed out")
	case errors.Is(err, ErrNotExist):
		writeHTTPError(w, http.StatusNotFound, "not found")
	case errors.Is(err, fs.ErrPermission):
		writeHTTPError(w, http.StatusForbidden, "permission denied")
	case errors.Is(err, ErrExist), errors.Is(err, ErrConflict), errors.Is(err, ErrLeaseLost),
		errors.Is(err, ErrIsDir), errors.Is(err, ErrNotDir), errors.Is(err, ErrNotEmpty):
		writeHTTPError(w, http.StatusConflict, err.Error())
	case errors.Is(err, ErrInvalid):
		writeHTTPError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrReadOnly):
		writeHTTPError(w, http.StatusMethodNotAllowed, "read-only")
	case errors.Is(err, ErrClosed):
		writeHTTPError(w, http.StatusServiceUnavailable, "file system is closed")
	default:
		writeHTTPError(w, http.StatusInternalServerError, "internal error")
	}
}
