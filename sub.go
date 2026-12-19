package vfs

// sub.go —— 子树视图：同一个 vfs，两种根。
//
// 集成方常需要「只看某棵子树」（例如 vbase 的公共区 = aic UFS 的 /public）。
// Sub 返回一个把 prefix 前缀加到所有路径上的 FS 视图：两个视图共享同一份
// 数据与后端，路径规则各自独立（子视图的 "/" = 整树的 prefix）。

import (
	"context"
	"io/fs"
	"strings"
	"time"
)

// Sub 返回 fsys 在 prefix 下的子树视图。prefix 必须是绝对虚拟路径（"/" 或
// "/a/b"，不含尾斜杠与 ".."）；prefix 为空或 "/" 时直接返回 fsys 本身。
// 子视图的 "/" 对应整树的 prefix。
//
// 视图不拥有底层：Close 不关闭底层 FS（同一棵树的其它视图继续可用）；
// CollectGarbage 透传底层（垃圾回收是整树语义）。
func Sub(fsys FS, prefix string) FS {
	if fsys == nil {
		return nil
	}
	if prefix == "" || prefix == "/" {
		return fsys
	}
	return subFS{fsys: fsys, prefix: prefix}
}

type subFS struct {
	fsys   FS
	prefix string
}

// join 把子视图路径映射到整树路径。非法路径（非绝对、含 ".." / "." / 空段）
// 原样或拼接后交给底层 cleanPath 拒绝——vfs 对路径是严格校验而非清理，
// 因此不会逃出子树。
func (s subFS) join(name string) string {
	if !strings.HasPrefix(name, "/") {
		return name
	}
	if name == "/" {
		return s.prefix
	}
	return s.prefix + name
}

func (s subFS) Open(name string) (File, error) { return s.fsys.Open(s.join(name)) }

func (s subFS) ReadDir(name string) ([]fs.DirEntry, error) {
	return s.fsys.ReadDir(s.join(name))
}

func (s subFS) Stat(name string) (fs.FileInfo, error) { return s.fsys.Stat(s.join(name)) }

func (s subFS) ReadFile(name string) ([]byte, error) { return s.fsys.ReadFile(s.join(name)) }

func (s subFS) ReadFileContext(ctx context.Context, name string) ([]byte, error) {
	return s.fsys.ReadFileContext(ctx, s.join(name))
}

func (s subFS) OpenContext(ctx context.Context, name string) (File, error) {
	return s.fsys.OpenContext(ctx, s.join(name))
}

func (s subFS) CreateContext(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
	return s.fsys.CreateContext(ctx, s.join(name), options)
}

func (s subFS) MkdirAll(name string, perm fs.FileMode) error {
	return s.fsys.MkdirAll(s.join(name), perm)
}

func (s subFS) Remove(name string) error { return s.fsys.Remove(s.join(name)) }

func (s subFS) RemoveAll(name string) error { return s.fsys.RemoveAll(s.join(name)) }

func (s subFS) Rename(oldName, newName string) error {
	return s.fsys.Rename(s.join(oldName), s.join(newName))
}

func (s subFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return s.fsys.WriteFile(s.join(name), data, perm)
}

func (s subFS) WriteFileContext(ctx context.Context, name string, data []byte, perm fs.FileMode) error {
	return s.fsys.WriteFileContext(ctx, s.join(name), data, perm)
}

func (s subFS) WriteFileIfHash(name, expectedHash string, data []byte, perm fs.FileMode) error {
	return s.fsys.WriteFileIfHash(s.join(name), expectedHash, data, perm)
}

func (s subFS) CollectGarbage(ctx context.Context, olderThan time.Duration) (int, error) {
	return s.fsys.CollectGarbage(ctx, olderThan)
}

// Close 不关闭底层（视图不拥有整树）。
func (s subFS) Close() error { return nil }

var _ FS = subFS{}
