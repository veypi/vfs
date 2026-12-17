//
// search.go
// Copyright (C) 2026 veypi <i@veypi.com>
//
// Distributed under terms of the MIT license.
//

package vfs

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strings"
)

// 走查与读取护栏（防止超大目录树/超大文件把内存吃光）：
//
//   - searchMaxFiles：走查收集的文件数上限（超出即停止走查）。
//   - searchDefaultDepth：未显式指定深度时的递归上限。
//   - searchGrepReadLimit：单文件整读上限（超过则嗅探文本并流式按行扫描）。
//   - searchSniffBytes：大文件文本嗅探字节数。
//
// 内存事故复盘（2026-11-28，plusco 设备 aic-pod 被整机 OOM 杀掉，自身堆 8.2GB）：
// grep 模式原先对每个候选文件整读，且二进制判定排在读完之后——于是一台
// 179GB / 164 万文件的机器上，单个 4GB 的 /swapfile 就能申请 4GB 堆；堆目标
// 随之棘轮到 8GB 量级且不回落（byte slice 几乎无指针，GC 扫描近乎 O(1)，所以
// CPU 不涨、也不报错，表现为"静默卡死"）。现改为：整读上限 8MB，超限走流式；
// 二进制判定挪到读取之前。
var (
	searchMaxFiles      = 20000
	searchDefaultDepth  = 32
	searchGrepReadLimit = 8 << 20
	searchSniffBytes    = 512
)

// searchSkipDirs 是 grep 模式不进入的目录名；以 "." 开头的目录两种模式都跳过。
var searchSkipDirs = map[string]bool{
	"node_modules":     true,
	"vendor":           true,
	"__pycache__":      true,
	"bower_components": true,
	"dist":             true,
	"build":            true,
	"target":           true,
	".next":            true,
	".nuxt":            true,
	"coverage":         true,
	".turbo":           true,
	".output":          true,
}

// errSearchFileCap 是候选文件数护栏的内部停止信号，不对外返回。
var errSearchFileCap = errors.New("vfs: search file cap reached")

// NewSearcher 返回基于 filesystem 的可选搜索能力：pattern 为空时按 glob 做
// 文件名搜索，pattern 非空时对 glob 命中的文件逐行做 RE2 内容匹配。
//
// 隐藏条目（以 "." 开头）始终跳过；grep 模式另跳过 searchSkipDirs 与二进制
// 文件。结果按修改时间降序（同一文件内按行号升序），命中路径相对搜索根。
// 搜索根本身不存在或无权限时返回该错误，不静默返回空结果；pattern 不是合法
// RE2 时返回 ErrInvalid。两种模式的无命中结果都是非 nil 空切片。
func NewSearcher(filesystem FS) Searcher {
	return &fsSearcher{fs: filesystem}
}

type fsSearcher struct {
	fs FS
}

func (s *fsSearcher) Search(ctx context.Context, root, glob, pattern string, limit, depth int, ignoreCase bool) ([]SearchMatch, error) {
	if ctx == nil {
		return nil, ErrInvalid
	}
	clean, _, err := cleanPath(root)
	if err != nil {
		return nil, err
	}
	rootInfo, err := s.fs.Stat(clean)
	if err != nil {
		return nil, err
	}
	if depth <= 0 {
		depth = searchDefaultDepth
	}
	if limit <= 0 {
		limit = 100
	}

	isGrep := pattern != ""
	var re *regexp.Regexp
	if isGrep {
		if ignoreCase {
			pattern = "(?i)" + pattern
		}
		if re, err = regexp.Compile(pattern); err != nil {
			return nil, fmt.Errorf("%w: invalid pattern: %v", ErrInvalid, err)
		}
	}

	prefix := "/"
	if clean != "/" {
		prefix = clean + "/"
	}
	rel := func(name string) string {
		if clean != "/" && name == clean {
			return path.Base(name)
		}
		return strings.TrimPrefix(name, prefix)
	}

	// Phase 1: collect matching files with their metadata.
	type fileMatch struct {
		path    string
		rel     string
		size    int64
		modTime int64
	}
	var files []fileMatch
	add := func(name string, info fs.FileInfo) {
		files = append(files, fileMatch{path: name, rel: rel(name), size: info.Size(), modTime: info.ModTime().Unix()})
	}

	if !rootInfo.IsDir() {
		if glob == "" || searchMatchGlob(glob, rel(clean)) {
			add(clean, rootInfo)
		}
	} else {
		var walk func(dir string, level int) error
		walk = func(dir string, level int) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			entries, err := s.fs.ReadDir(dir)
			if err != nil {
				// 不可读的子目录不阻断整次搜索；根本身已在上面显式校验。
				return nil
			}
			for _, entry := range entries {
				name := entry.Name()
				if strings.HasPrefix(name, ".") {
					continue
				}
				full := path.Join(dir, name)
				if entry.IsDir() {
					if level+1 >= depth || (isGrep && searchSkipDirs[name]) {
						continue
					}
					if err := walk(full, level+1); err != nil {
						return err
					}
					continue
				}
				if glob != "" && !searchMatchGlob(glob, rel(full)) {
					continue
				}
				info, err := entry.Info()
				if err != nil {
					continue
				}
				add(full, info)
				if len(files) >= searchMaxFiles {
					return errSearchFileCap
				}
			}
			return nil
		}
		if err := walk(clean, 0); err != nil && !errors.Is(err, errSearchFileCap) {
			return nil, err
		}
	}

	// Sort files by mod time desc (stable for deterministic results).
	sort.SliceStable(files, func(i, j int) bool {
		return files[i].modTime > files[j].modTime
	})

	// Phase 2: glob mode — file-level results.
	if !isGrep {
		results := make([]SearchMatch, 0, min(len(files), limit))
		for _, fm := range files {
			results = append(results, SearchMatch{Path: fm.rel, Size: fm.size, ModTime: fm.modTime})
		}
		if len(results) > limit {
			results = results[:limit]
		}
		return results, nil
	}

	// Phase 2: grep mode — scan file contents line by line.
	// 非 nil 空切片：无命中也序列化成 []（与 glob 模式一致，不返回 null）。
	results := make([]SearchMatch, 0)
	for _, fm := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		remaining := limit - len(results)
		lines, err := s.grepFile(ctx, fm.path, fm.size, re, remaining)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		for _, line := range lines {
			results = append(results, SearchMatch{
				Path:    fm.rel,
				Size:    fm.size,
				ModTime: fm.modTime,
				LineNum: line.LineNum,
				Line:    line.Line,
				Column:  line.Column,
			})
			if len(results) >= limit {
				return results[:limit], nil
			}
		}
	}
	return results, nil
}

// searchLineMatch is a raw content match before it is attached to its file.
type searchLineMatch struct {
	LineNum int
	Line    string
	Column  int
}

// grepFile reads a file line by line. Files up to searchGrepReadLimit are read
// whole; larger files are sniffed for text and then streamed, so one huge file
// cannot pull its full size into memory.
func (s *fsSearcher) grepFile(ctx context.Context, name string, size int64, re *regexp.Regexp, limit int) ([]searchLineMatch, error) {
	handle, err := s.fs.OpenContext(ctx, name)
	if err != nil {
		return nil, err
	}
	defer handle.Close()
	if size <= int64(searchGrepReadLimit) {
		data, err := io.ReadAll(handle)
		if err != nil {
			return nil, err
		}
		if searchIsBinary(data) {
			return nil, nil
		}
		return searchGrepLines(bytes.NewReader(data), re, limit)
	}
	head := make([]byte, searchSniffBytes)
	n, err := io.ReadFull(handle, head)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, err
	}
	head = head[:n]
	if searchIsBinary(head) {
		return nil, nil
	}
	// 行号与整读路径一致：自文件第 1 行起算。
	return searchGrepLines(io.MultiReader(bytes.NewReader(head), handle), re, limit)
}

func searchGrepLines(r io.Reader, re *regexp.Regexp, limit int) ([]searchLineMatch, error) {
	var results []searchLineMatch
	if limit <= 0 {
		return results, nil
	}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024) // max 1MB per line
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := scanner.Text()
		locs := re.FindStringIndex(line)
		if locs == nil {
			continue
		}
		results = append(results, searchLineMatch{LineNum: lineNum, Line: line, Column: locs[0] + 1})
		if len(results) >= limit {
			return results, nil
		}
	}
	return results, scanner.Err()
}

// searchIsBinary reports whether data looks binary (a null byte in the first 8KB).
func searchIsBinary(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	return bytes.IndexByte(data[:min(len(data), 8192)], 0) >= 0
}

// searchMatchGlob reports whether name matches pattern: ** spans path
// segments, * and ? stay within one segment. Both use "/" as separator.
func searchMatchGlob(pattern, name string) bool {
	patParts := strings.Split(pattern, "/")
	nameParts := strings.Split(name, "/")
	n, m := len(patParts), len(nameParts)

	dp := make([][]bool, n+1)
	for i := range dp {
		dp[i] = make([]bool, m+1)
	}
	dp[0][0] = true
	for i := 1; i <= n && patParts[i-1] == "**"; i++ {
		dp[i][0] = true
	}
	for i := 1; i <= n; i++ {
		for j := 1; j <= m; j++ {
			if patParts[i-1] == "**" {
				dp[i][j] = dp[i-1][j] || dp[i][j-1]
				continue
			}
			matched, _ := path.Match(patParts[i-1], nameParts[j-1])
			dp[i][j] = matched && dp[i-1][j-1]
		}
	}
	return dp[n][m]
}
