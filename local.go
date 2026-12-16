package vfs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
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
	return &localFS{root: absolute, locks: map[string]*localPathLock{}, syncDirectories: cfg.SyncDirectories}, nil
}

func (f *localFS) lockPaths(names ...string) func() {
	keys := append([]string(nil), names...)
	sort.Strings(keys)
	locks := make([]*localPathLock, 0, len(keys))
	f.locksMu.Lock()
	for i, key := range keys {
		if i > 0 && key == keys[i-1] {
			continue
		}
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
		for i, key := range keys {
			if i > 0 && key == keys[i-1] {
				continue
			}
			lock := f.locks[key]
			lock.refs--
			if lock.refs == 0 {
				delete(f.locks, key)
			}
		}
	}
}

func (f *localFS) real(clean string) string {
	if clean == "/" {
		return f.root
	}
	return filepath.Join(f.root, filepath.FromSlash(strings.TrimPrefix(clean, "/")))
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

func (f *localFS) Open(name string) (fs.File, error) {
	clean, err := f.prepare("open", name)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(f.real(clean))
	if err != nil {
		return nil, localError("open", name, err)
	}
	if err == nil {
		info, statErr := file.Stat()
		if statErr != nil {
			file.Close()
			return nil, localError("open", name, statErr)
		}
		if info.IsDir() {
			file.Close()
			return nil, pathError("open", name, ErrIsDir)
		}
	}
	return &localReadFile{File: file}, localError("open", name, err)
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
	data, err := os.ReadFile(f.real(clean))
	if err != nil {
		return nil, localError("read", name, err)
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
	entries, err := os.ReadDir(f.real(clean))
	return entries, localError("readdir", name, err)
}

func (f *localFS) Stat(name string) (fs.FileInfo, error) {
	clean, err := f.prepare("stat", name)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(f.real(clean))
	return info, localError("stat", name, err)
}

func (f *localFS) MkdirAll(name string, perm fs.FileMode) error {
	clean, err := f.prepare("mkdir", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return nil
	}
	target := f.real(clean)
	if err := os.MkdirAll(target, perm); err != nil {
		return localError("mkdir", name, err)
	}
	return localError("mkdir", name, f.syncDirectoryTree(target))
}

func (f *localFS) Remove(name string) error {
	clean, err := f.prepare("remove", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("remove", name, ErrInvalid)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	target := f.real(clean)
	if err := os.Remove(target); err != nil {
		return localError("remove", name, err)
	}
	return localError("remove", name, f.syncDirectoryTree(filepath.Dir(target)))
}

func (f *localFS) RemoveAll(name string) error {
	clean, err := f.prepare("removeall", name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("removeall", name, ErrInvalid)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	target := f.real(clean)
	if err := os.RemoveAll(target); err != nil {
		return localError("removeall", name, err)
	}
	if err := f.syncDirectoryTree(filepath.Dir(target)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return localError("removeall", name, err)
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
		return pathError("rename", oldName, ErrInvalid)
	}
	unlock := f.lockPaths(oldClean, newClean)
	defer unlock()
	if err := os.MkdirAll(filepath.Dir(f.real(newClean)), 0o755); err != nil {
		return localError("rename", oldName, err)
	}
	oldTarget, newTarget := f.real(oldClean), f.real(newClean)
	if err := os.Rename(oldTarget, newTarget); err != nil {
		return localError("rename", oldName, err)
	}
	return localError("rename", oldName, f.syncDirectoryTree(filepath.Dir(oldTarget), filepath.Dir(newTarget)))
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
		return pathError("write", name, ErrIsDir)
	}
	unlock := f.lockPaths(clean)
	defer unlock()
	target := f.real(clean)
	if info, statErr := os.Stat(target); statErr == nil {
		if info.IsDir() {
			return pathError("write", name, ErrIsDir)
		}
		perm = info.Mode().Perm()
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return localError("write", name, statErr)
	}
	if conditional {
		current, hashErr := fileSHA256(target)
		if hashErr != nil {
			return localError("write", name, hashErr)
		}
		if current != expected {
			return pathError("write", name, ErrConflict)
		}
	}
	return localError("write", name, writeLocalAtomic(f.root, target, data, perm, f.syncDirectories))
}

func (f *localFS) Create(name string) (File, error) {
	clean, err := f.prepare("create", name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create", name, ErrIsDir)
	}
	unlock := f.lockPaths(clean)
	target := f.real(clean)
	perm := fs.FileMode(0o666)
	if info, statErr := os.Stat(target); statErr == nil {
		if info.IsDir() {
			unlock()
			return nil, pathError("create", name, ErrIsDir)
		}
		perm = info.Mode().Perm()
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		unlock()
		return nil, localError("create", name, statErr)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		unlock()
		return nil, localError("create", name, err)
	}
	temp, err := os.CreateTemp(filepath.Dir(target), ".vfs-write-")
	if err != nil {
		unlock()
		return nil, localError("create", name, err)
	}
	if err := temp.Chmod(perm); err != nil {
		temp.Close()
		os.Remove(temp.Name())
		unlock()
		return nil, localError("create", name, err)
	}
	return &localWriteFile{File: temp, root: f.root, target: target, name: filepath.Base(target), unlock: unlock, syncDirectories: f.syncDirectories}, nil
}

func (f *localFS) CreateExclusive(name string, perm fs.FileMode) (File, error) {
	clean, err := f.prepare("create_exclusive", name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create_exclusive", name, ErrExist)
	}
	target := f.real(clean)
	if _, err := os.Lstat(target); err == nil {
		return nil, pathError("create_exclusive", name, ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, localError("create_exclusive", name, err)
	}
	unlock := f.lockPaths(clean)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		unlock()
		return nil, localError("create_exclusive", name, err)
	}
	file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDWR, perm)
	if err != nil {
		unlock()
		return nil, localError("create_exclusive", name, err)
	}
	if err := f.syncDirectoryTree(filepath.Dir(target)); err != nil {
		file.Close()
		os.Remove(target)
		unlock()
		return nil, localError("create_exclusive", name, err)
	}
	return &localExclusiveFile{File: file, unlock: unlock}, nil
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
	return nil
}

type localReadFile struct{ *os.File }

func (f *localReadFile) Write([]byte) (int, error)          { return 0, ErrReadOnly }
func (f *localReadFile) WriteAt([]byte, int64) (int, error) { return 0, ErrReadOnly }

type localWriteFile struct {
	*os.File
	root            string
	target          string
	name            string
	unlock          func()
	syncDirectories bool
	closed          bool
}

func (f *localWriteFile) Stat() (fs.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return nil, err
	}
	return fileInfo{name: f.name, size: info.Size(), mode: info.Mode(), modTime: info.ModTime()}, nil
}

func (f *localWriteFile) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	defer f.unlock()
	defer os.Remove(f.File.Name())
	if err := f.File.Sync(); err != nil {
		f.File.Close()
		return err
	}
	if err := f.File.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.File.Name(), f.target); err != nil {
		return err
	}
	if !f.syncDirectories {
		return nil
	}
	return syncLocalDirectories(f.root, filepath.Dir(f.target))
}

type localExclusiveFile struct {
	*os.File
	unlock func()
	once   sync.Once
}

func (f *localExclusiveFile) Close() error {
	var err error
	f.once.Do(func() {
		err = f.File.Sync()
		if closeErr := f.File.Close(); err == nil {
			err = closeErr
		}
		f.unlock()
	})
	return err
}

func writeLocalAtomic(root, target string, data []byte, perm fs.FileMode, syncDirectories bool) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(target), ".vfs-write-")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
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
	if err := os.Rename(name, target); err != nil {
		return err
	}
	if !syncDirectories {
		return nil
	}
	return syncLocalDirectories(root, filepath.Dir(target))
}

func fileSHA256(name string) (string, error) {
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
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

func localError(op, name string, err error) error {
	if err == nil {
		return nil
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
