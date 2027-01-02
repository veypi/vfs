package vfs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type localPathLock struct {
	mu   sync.Mutex
	refs int
}

type localFS struct {
	root            string
	rootDir         *os.Root
	locksMu         sync.Mutex
	locks           map[string]*localPathLock
	syncDirectories bool
	closed          atomic.Bool
}

func openLocal(cfg LocalConfig) (FS, error) {
	absolute, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absolute, 0o755); err != nil {
		return nil, err
	}
	rootDir, err := os.OpenRoot(absolute)
	if err != nil {
		return nil, err
	}
	return &localFS{root: absolute, rootDir: rootDir, locks: map[string]*localPathLock{}, syncDirectories: cfg.SyncDirectories}, nil
}

func (f *localFS) lockPaths(names ...string) func() {
	keys := append([]string(nil), names...)
	sort.Strings(keys)
	uniqueKeys := keys[:0]
	for _, key := range keys {
		if len(uniqueKeys) == 0 || uniqueKeys[len(uniqueKeys)-1] != key {
			uniqueKeys = append(uniqueKeys, key)
		}
	}
	keys = uniqueKeys
	locks := make([]*localPathLock, 0, len(keys))
	f.locksMu.Lock()
	for _, key := range keys {
		lock := f.locks[key]
		if lock == nil {
			lock = &localPathLock{}
			f.locks[key] = lock
		}
		lock.refs++
		locks = append(locks, lock)
	}
	f.locksMu.Unlock()
	for _, lock := range locks {
		lock.mu.Lock()
	}
	return func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].mu.Unlock()
		}
		f.locksMu.Lock()
		defer f.locksMu.Unlock()
		for i := 0; i < len(locks); i++ {
			lock := locks[i]
			lock.refs--
			if lock.refs == 0 {
				delete(f.locks, keys[i])
			}
		}
	}
}

// real 只供内部目录 fsync 定位物理目录使用，绝不进入返回给调用方的 error。
func (f *localFS) real(clean string) string {
	if clean == "/" {
		return f.root
	}
	return filepath.Join(f.root, filepath.FromSlash(strings.TrimPrefix(clean, "/")))
}

// rootRel 把已校验的逻辑绝对路径转为 os.Root 使用的相对名（根为 "."）。
func rootRel(clean string) string {
	if clean == "/" {
		return "."
	}
	return strings.TrimPrefix(clean, "/")
}

func (f *localFS) ready() error {
	if f.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (f *localFS) checkNoSymlink(clean string) error {
	current := f.root
	for _, part := range strings.Split(strings.TrimPrefix(clean, "/"), "/") {
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return nil
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return ErrInvalid
		}
	}
	return nil
}

func (f *localFS) prepare(op, name string) (string, error) {
	if err := f.ready(); err != nil {
		return "", pathError(op, name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return "", err
	}
	if err := f.checkNoSymlink(clean); err != nil {
		return "", pathError(op, name, err)
	}
	return clean, nil
}

func (f *localFS) Open(name string) (File, error) {
	return f.openRead(context.Background(), name)
}

// OpenContext opens a read handle bound to ctx. Reads observe the context, so
// a cancelled context aborts the transfer instead of blocking the caller.
func (f *localFS) OpenContext(ctx context.Context, name string) (File, error) {
	if ctx == nil {
		return nil, pathError("open", name, ErrInvalid)
	}
	return f.openRead(ctx, name)
}

func (f *localFS) openRead(ctx context.Context, name string) (File, error) {
	clean, err := f.prepare("open", name)
	if err != nil {
		return nil, err
	}
	if err := contextError(ctx); err != nil {
		return nil, pathError("open", name, err)
	}
	file, err := f.rootDir.Open(rootRel(clean))
	if err != nil {
		return nil, localError("open", clean, err)
	}
	info, statErr := file.Stat()
	if statErr != nil {
		_ = file.Close()
		return nil, localError("open", clean, statErr)
	}
	if info.IsDir() {
		_ = file.Close()
		return nil, pathError("open", clean, ErrIsDir)
	}
	return &localReadFile{File: file, ctx: ctx, path: clean}, nil
}

func (f *localFS) ReadFile(name string) ([]byte, error) {
	return f.ReadFileContext(context.Background(), name)
}

func (f *localFS) ReadFileContext(ctx context.Context, name string) ([]byte, error) {
	if ctx == nil {
		return nil, pathError("read", name, ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, pathError("read", name, err)
	}
	clean, err := f.prepare("read", name)
	if err != nil {
		return nil, err
	}
	data, err := f.rootDir.ReadFile(rootRel(clean))
	if err != nil {
		return nil, localError("read", clean, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, pathError("read", name, err)
	}
	return data, nil
}

func (f *localFS) ReadDir(name string) ([]fs.DirEntry, error) {
	clean, err := f.prepare("readdir", name)
	if err != nil {
		return nil, err
	}
	dir, err := f.rootDir.Open(rootRel(clean))
	if err != nil {
		return nil, localError("readdir", clean, err)
	}
	defer dir.Close()
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return entries, localError("readdir", clean, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	return entries, nil
}

func (f *localFS) Stat(name string) (fs.FileInfo, error) {
	clean, err := f.prepare("stat", name)
	if err != nil {
		return nil, err
	}
	info, err := f.rootDir.Stat(rootRel(clean))
	if err != nil {
		return nil, localError("stat", clean, err)
	}
	return info, nil
}

func (f *localFS) MkdirAll(name string, perm fs.FileMode) error {
	clean, err := f.prepare("mkdir", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return nil
	}
	if err := f.rootDir.MkdirAll(rootRel(clean), perm.Perm()); err != nil {
		return localError("mkdir", clean, err)
	}
	return localError("mkdir", clean, f.syncDirectoryTree(f.real(clean)))
}

func (f *localFS) Remove(name string) error {
	clean, err := f.prepare("remove", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("remove", clean, ErrInvalid)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	if err := f.rootDir.Remove(rootRel(clean)); err != nil {
		return localError("remove", clean, err)
	}
	return localError("remove", clean, f.syncDirectoryTree(filepath.Dir(f.real(clean))))
}

func (f *localFS) RemoveAll(name string) error {
	clean, err := f.prepare("removeall", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("removeall", clean, ErrInvalid)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	if err := f.rootDir.RemoveAll(rootRel(clean)); err != nil {
		return localError("removeall", clean, err)
	}
	if err := f.syncDirectoryTree(filepath.Dir(f.real(clean))); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return localError("removeall", clean, err)
	}
	return nil
}

func (f *localFS) Rename(oldName, newName string) error {
	oldClean, err := f.prepare("rename", oldName)
	if err != nil {
		return err
	}
	newClean, err := f.prepare("rename", newName)
	if err != nil {
		return err
	}
	if oldClean == "/" || newClean == "/" || pathWithin(oldClean, newClean) {
		return pathError("rename", oldClean, ErrInvalid)
	}
	unlock := f.lockPaths(oldClean, newClean)
	defer unlock()
	if err := f.rootDir.MkdirAll(rootRel(path.Dir(newClean)), 0o755); err != nil {
		return localError("rename", oldClean, err)
	}
	if err := f.rootDir.Rename(rootRel(oldClean), rootRel(newClean)); err != nil {
		return localError("rename", oldClean, err)
	}
	return localError("rename", oldClean, f.syncDirectoryTree(filepath.Dir(f.real(oldClean)), filepath.Dir(f.real(newClean))))
}

func (f *localFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return f.writeFile(name, "", data, perm, false)
}

func (f *localFS) WriteFileContext(ctx context.Context, name string, data []byte, perm fs.FileMode) error {
	if ctx == nil {
		return pathError("write", name, ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return pathError("write", name, err)
	}
	return f.writeFile(name, "", data, perm, false)
}

func (f *localFS) WriteFileIfHash(name, expectedHash string, data []byte, perm fs.FileMode) error {
	if !validSHA256(expectedHash) {
		return pathError("write", name, ErrInvalid)
	}
	return f.writeFile(name, expectedHash, data, perm, true)
}

func (f *localFS) writeFile(name, expected string, data []byte, perm fs.FileMode, conditional bool) error {
	clean, err := f.prepare("write", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("write", clean, ErrIsDir)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	if info, statErr := f.rootDir.Stat(rootRel(clean)); statErr == nil {
		if info.IsDir() {
			return pathError("write", clean, ErrIsDir)
		}
		perm = info.Mode().Perm()
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return localError("write", clean, statErr)
	}
	if conditional {
		current, hashErr := f.fileSHA256(rootRel(clean))
		if hashErr != nil {
			return localError("write", clean, hashErr)
		}
		if current != expected {
			return pathError("write", clean, ErrConflict)
		}
	}
	return localError("write", clean, f.writeLocalAtomic(clean, data, perm))
}

// createTempFile 在 rootDir 内的目标父目录下用 O_EXCL 创建随机暂存文件，
// 返回相对名供后续 Root.Rename/Remove 使用，全程不经宿主绝对路径。
func (f *localFS) createTempFile(parentRel string, perm fs.FileMode) (*os.File, string, error) {
	for i := 0; i < 128; i++ {
		var raw [8]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, "", err
		}
		rel := ".vfs-write-" + hex.EncodeToString(raw[:])
		if parentRel != "." {
			rel = parentRel + "/" + rel
		}
		file, err := f.rootDir.OpenFile(rel, os.O_CREATE|os.O_EXCL|os.O_RDWR, perm.Perm())
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		return file, rel, nil
	}
	return nil, "", fs.ErrExist
}

func (f *localFS) writeLocalAtomic(clean string, data []byte, perm fs.FileMode) error {
	targetRel := rootRel(clean)
	parentRel := rootRel(path.Dir(clean))
	if err := f.rootDir.MkdirAll(parentRel, 0o755); err != nil {
		return err
	}
	temp, tempRel, err := f.createTempFile(parentRel, perm)
	if err != nil {
		return err
	}
	defer f.rootDir.Remove(tempRel)
	if _, err = temp.Write(data); err == nil {
		err = temp.Chmod(perm)
	}
	if err == nil {
		err = temp.Sync()
	}
	if closeErr := temp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := f.rootDir.Rename(tempRel, targetRel); err != nil {
		return err
	}
	return f.syncDirectoryTree(filepath.Dir(f.real(clean)))
}

// CreateContext opens a staged write handle bound to ctx. The staged content
// becomes visible only when Close succeeds; Abort discards it.
func (f *localFS) CreateContext(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
	if ctx == nil {
		return nil, pathError("create", name, ErrInvalid)
	}
	if err := contextError(ctx); err != nil {
		return nil, pathError("create", name, err)
	}
	if err := validateWriteOptions(options); err != nil {
		return nil, pathError("create", name, err)
	}
	if options.Exclusive {
		return f.createExclusive(ctx, name, options)
	}
	clean, err := f.prepare("create", name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create", clean, ErrIsDir)
	}
	unlock := f.lockPaths(clean)
	targetRel := rootRel(clean)
	perm := options.Perm
	if perm == 0 {
		perm = 0o666
	}
	if info, statErr := f.rootDir.Stat(targetRel); statErr == nil {
		if info.IsDir() {
			unlock()
			return nil, pathError("create", clean, ErrIsDir)
		}
		perm = info.Mode().Perm()
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		unlock()
		return nil, localError("create", clean, statErr)
	}
	if err := f.rootDir.MkdirAll(path.Dir(targetRel), 0o755); err != nil {
		unlock()
		return nil, localError("create", clean, err)
	}
	temp, tempRel, err := f.createTempFile(path.Dir(targetRel), perm)
	if err != nil {
		unlock()
		return nil, localError("create", clean, err)
	}
	if err := temp.Chmod(perm); err != nil {
		_ = temp.Close()
		_ = f.rootDir.Remove(tempRel)
		unlock()
		return nil, localError("create", clean, err)
	}
	return &localWriteFile{File: temp, fs: f, tempRel: tempRel, targetRel: targetRel,
		path: clean, unlock: unlock, ctx: ctx, expectedHash: options.ExpectedHash,
		unexpectedHashes: append([]string(nil), options.UnexpectedHashes...)}, nil
}

// createExclusive reserves the target name with an empty placeholder and
// stages the content beside it. The placeholder keeps the name reserved and
// stays empty until the staged content is published.
func (f *localFS) createExclusive(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
	if err := contextError(ctx); err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	clean, err := f.prepare("create_exclusive", name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create_exclusive", clean, ErrExist)
	}
	targetRel := rootRel(clean)
	if _, err := f.rootDir.Lstat(targetRel); err == nil {
		return nil, pathError("create_exclusive", clean, ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, localError("create_exclusive", clean, err)
	}
	unlock := f.lockPaths(clean)
	if err := f.rootDir.MkdirAll(path.Dir(targetRel), 0o755); err != nil {
		unlock()
		return nil, localError("create_exclusive", clean, err)
	}
	perm := options.Perm
	if perm == 0 {
		perm = 0o666
	}
	placeholder, err := f.rootDir.OpenFile(targetRel, os.O_CREATE|os.O_EXCL|os.O_RDWR, perm.Perm())
	if err != nil {
		unlock()
		if errors.Is(err, fs.ErrExist) {
			return nil, pathError("create_exclusive", clean, ErrExist)
		}
		return nil, localError("create_exclusive", clean, err)
	}
	if err := f.syncDirectoryTree(f.real(path.Dir(clean))); err != nil {
		_ = placeholder.Close()
		_ = f.rootDir.Remove(targetRel)
		unlock()
		return nil, localError("create_exclusive", clean, err)
	}
	temp, tempRel, err := f.createTempFile(path.Dir(targetRel), perm)
	if err != nil {
		_ = placeholder.Close()
		_ = f.rootDir.Remove(targetRel)
		unlock()
		return nil, localError("create_exclusive", clean, err)
	}
	if err := temp.Chmod(perm); err != nil {
		_ = temp.Close()
		_ = f.rootDir.Remove(tempRel)
		_ = placeholder.Close()
		_ = f.rootDir.Remove(targetRel)
		unlock()
		return nil, localError("create_exclusive", clean, err)
	}
	_ = placeholder.Close()
	return &localExclusiveFile{File: temp, fs: f, tempRel: tempRel, targetRel: targetRel,
		path: clean, unlock: unlock, ctx: ctx}, nil
}

func (f *localFS) syncDirectoryTree(directories ...string) error {
	if !f.syncDirectories {
		return nil
	}
	return syncLocalDirectories(f.root, directories...)
}

func (f *localFS) CollectGarbage(ctx context.Context, olderThan time.Duration) (int, error) {
	if err := f.ready(); err != nil {
		return 0, err
	}
	if olderThan < 0 {
		return 0, ErrInvalid
	}
	if ctx == nil {
		return 0, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return 0, nil
}

func (f *localFS) Close() error {
	f.closed.Store(true)
	// rootDir 由 os.Root 自身的 GC cleanup 回收句柄：Close 后已打开的暂存写句柄
	// 仍可通过 rootDir 完成发布（Close 契约要求已有句柄保持有效），而新操作已在
	// prepare/ready 阶段被 ErrClosed 拦截，不会触碰 rootDir。
	return nil
}

type localReadFile struct {
	*os.File
	ctx  context.Context
	path string
}

func (f *localReadFile) Read(p []byte) (int, error) {
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.Read(p)
	return n, localError("read", f.path, err)
}

func (f *localReadFile) ReadAt(p []byte, off int64) (int, error) {
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.ReadAt(p, off)
	return n, localError("read", f.path, err)
}

func (f *localReadFile) Sync() error {
	if err := contextError(f.ctx); err != nil {
		return err
	}
	return localError("sync", f.path, f.File.Sync())
}

func (f *localReadFile) Write([]byte) (int, error)          { return 0, ErrReadOnly }
func (f *localReadFile) WriteAt([]byte, int64) (int, error) { return 0, ErrReadOnly }

type localWriteFile struct {
	*os.File
	fs               *localFS
	tempRel          string
	targetRel        string
	path             string
	unlock           func()
	expectedHash     string
	unexpectedHashes []string
	ctx              context.Context
	mu               sync.Mutex
	closed           bool
}

func (f *localWriteFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return nil, localError("stat", f.path, err)
	}
	return fileInfo{name: path.Base(f.path), size: info.Size(), mode: info.Mode(), modTime: info.ModTime()}, nil
}

func (f *localWriteFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.Write(p)
	return n, localError("write", f.path, err)
}

func (f *localWriteFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.WriteAt(p, off)
	return n, localError("write", f.path, err)
}

func (f *localWriteFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return err
	}
	return localError("write", f.path, f.File.Sync())
}

// Close publishes the staged content. A cancelled handle context discards the
// staged content instead of publishing a partial file.
func (f *localWriteFile) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer f.unlock()
	defer f.fs.rootDir.Remove(f.tempRel)
	if err := contextError(f.ctx); err != nil {
		_ = f.File.Close()
		return err
	}
	if len(f.unexpectedHashes) != 0 {
		current, err := f.fs.fileSHA256(f.targetRel)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			// If-None-Match allows a target that is still missing at publish.
		case err != nil:
			_ = f.File.Close()
			return localError("write", f.path, err)
		case containsHash(f.unexpectedHashes, current):
			_ = f.File.Close()
			return pathError("write", f.path, ErrConflict)
		}
	}
	if f.expectedHash != "" {
		current, err := f.fs.fileSHA256(f.targetRel)
		if err != nil {
			_ = f.File.Close()
			return localError("write", f.path, err)
		}
		if current != f.expectedHash {
			_ = f.File.Close()
			return pathError("write", f.path, ErrConflict)
		}
	}
	if err := f.File.Sync(); err != nil {
		_ = f.File.Close()
		return localError("write", f.path, err)
	}
	if err := f.File.Close(); err != nil {
		return localError("write", f.path, err)
	}
	if err := f.fs.rootDir.Rename(f.tempRel, f.targetRel); err != nil {
		return localError("write", f.path, err)
	}
	return localError("write", f.path, f.fs.syncDirectoryTree(filepath.Dir(f.fs.real(f.path))))
}

// Abort discards the staged content without publishing it. It is idempotent
// and a no-op after Close.
func (f *localWriteFile) Abort() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer f.unlock()
	_ = f.File.Close()
	_ = f.fs.rootDir.Remove(f.tempRel)
	return nil
}

type localExclusiveFile struct {
	*os.File
	fs        *localFS
	tempRel   string
	targetRel string
	path      string
	unlock    func()
	ctx       context.Context
	mu        sync.Mutex
	closed    bool
}

func (f *localExclusiveFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return nil, localError("stat", f.path, err)
	}
	return fileInfo{name: path.Base(f.path), size: info.Size(), mode: info.Mode(), modTime: info.ModTime()}, nil
}

func (f *localExclusiveFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.Write(p)
	return n, localError("write", f.path, err)
}

func (f *localExclusiveFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	n, err := f.File.WriteAt(p, off)
	return n, localError("write", f.path, err)
}

func (f *localExclusiveFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return err
	}
	return localError("write", f.path, f.File.Sync())
}

// Close publishes the staged content over the reserved placeholder. A failed
// or cancelled publish removes the placeholder so that no empty file is left
// behind.
func (f *localExclusiveFile) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer f.unlock()
	defer f.fs.rootDir.Remove(f.tempRel)
	published := false
	defer func() {
		if !published {
			_ = f.fs.rootDir.Remove(f.targetRel)
		}
	}()
	if err := contextError(f.ctx); err != nil {
		_ = f.File.Close()
		return err
	}
	if err := f.File.Sync(); err != nil {
		_ = f.File.Close()
		return localError("write", f.path, err)
	}
	if err := f.File.Close(); err != nil {
		return localError("write", f.path, err)
	}
	if err := f.fs.rootDir.Rename(f.tempRel, f.targetRel); err != nil {
		return localError("write", f.path, err)
	}
	published = true
	return localError("write", f.path, f.fs.syncDirectoryTree(filepath.Dir(f.fs.real(f.path))))
}

// Abort discards the staged content and releases the reserved name.
func (f *localExclusiveFile) Abort() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer f.unlock()
	_ = f.File.Close()
	_ = f.fs.rootDir.Remove(f.tempRel)
	_ = f.fs.rootDir.Remove(f.targetRel)
	return nil
}

func (f *localFS) fileSHA256(rel string) (string, error) {
	file, err := f.rootDir.Open(rel)
	if err != nil {
		return "", err
	}
	defer file.Close()
	return fileSHA256Bytes(file)
}

func fileSHA256(name string) (string, error) {
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer file.Close()
	return fileSHA256Bytes(file)
}

func fileSHA256Bytes(r io.Reader) (string, error) {
	hash := sha256.New()
	if _, err := io.Copy(hash, r); err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func validSHA256(value string) bool {
	if len(value) != 71 || !strings.HasPrefix(value, "sha256:") {
		return false
	}
	for _, r := range value[7:] {
		if r >= '0' && r <= '9' || r >= 'a' && r <= 'f' {
			continue
		}
		return false
	}
	return true
}

// localError 是 localFS 返回 OS 错误的唯一出口：在进入 error chain 的起点
// 一次性剥掉携带物理路径的 *fs.PathError / *os.LinkError / *os.SyscallError
// 包装，只保留 errno 或哨兵 cause，再用逻辑路径生成唯一一层 *fs.PathError。
// 调用方不得再对 localError 的返回值重复包裹 PathError。
func localError(op, name string, err error) error {
	if err == nil {
		return nil
	}
	if err == io.EOF {
		return io.EOF
	}
unwrapLoop:
	for {
		switch e := err.(type) {
		case *fs.PathError:
			err = e.Err
		case *os.LinkError:
			err = e.Err
		case *os.SyscallError:
			err = e.Err
		default:
			break unwrapLoop
		}
	}
	if err == nil {
		err = ErrInvalid
	}
	switch {
	case errors.Is(err, syscall.ENOTEMPTY):
		err = ErrNotEmpty
	case errors.Is(err, syscall.EISDIR):
		err = ErrIsDir
	case errors.Is(err, syscall.ENOTDIR):
		err = ErrNotDir
	}
	return pathError(op, name, err)
}
