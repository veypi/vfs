// Package vfs provides a small POSIX-like virtual file system with identical
// local and distributed semantics. It deliberately contains no authentication,
// authorization, quota, or version-control policy.
package vfs

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"time"
)

// Backend selects the storage implementation used by Open.
type Backend string

const (
	BackendLocal    Backend = "local"
	BackendPostgres Backend = "postgres"
)

const (
	DefaultInlineMax = 256 * 1024
	DefaultLeaseTTL  = time.Minute
)

// Config is the complete backend configuration. Fields for an unselected
// backend must be left at their zero values.
type Config struct {
	Backend Backend
	Volume  string

	Local    LocalConfig
	Postgres PostgresConfig
}

type LocalConfig struct {
	Root string
	// SyncDirectories also fsyncs directory entries after metadata mutations.
	// Staged file contents are synced on Close regardless of this option.
	SyncDirectories bool
}

type PostgresConfig struct {
	DB      *sql.DB
	Objects ObjectStore

	// InlineMax is the largest file stored directly in PostgreSQL. Larger
	// files are written to Objects. Zero uses DefaultInlineMax.
	InlineMax int
	// LeaseTTL controls read pins and write leases. Zero uses DefaultLeaseTTL.
	LeaseTTL time.Duration
}

// FS is the common local and distributed file-system contract.
type FS interface {
	fs.FS
	fs.ReadDirFS
	fs.StatFS

	ReadFile(name string) ([]byte, error)
	// ReadFileContext reads a whole file and cancels database/object I/O when
	// ctx is done. Local disk system calls are checked before and after.
	ReadFileContext(ctx context.Context, name string) ([]byte, error)
	Create(name string) (File, error)
	CreateExclusive(name string, perm fs.FileMode) (File, error)
	MkdirAll(name string, perm fs.FileMode) error
	Remove(name string) error
	RemoveAll(name string) error
	Rename(oldName, newName string) error
	WriteFile(name string, data []byte, perm fs.FileMode) error
	// WriteFileContext publishes a whole file and cancels staging/upload when
	// ctx is done. A successful publish is not converted into a cancellation.
	WriteFileContext(ctx context.Context, name string, data []byte, perm fs.FileMode) error
	WriteFileIfHash(name, expectedHash string, data []byte, perm fs.FileMode) error

	// CollectGarbage removes unreferenced content older than olderThan. Local
	// filesystems have no separate content garbage and return (0, nil).
	CollectGarbage(ctx context.Context, olderThan time.Duration) (int, error)
	// Close rejects new file-system operations. Existing handles remain valid
	// and must still be closed by the caller.
	Close() error
}

// File supports the operations required by editors, vsh, and go-git. Files
// returned for reading return ErrReadOnly from write methods. Write handles
// created by Create or CreateExclusive publish their contents on Close.
type File interface {
	fs.File
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt
	io.Seeker
	Sync() error
}

// Open constructs a file system. It never falls back to another backend:
// failure of the configured backend is returned to the caller.
func Open(ctx context.Context, cfg Config) (FS, error) {
	if ctx == nil {
		return nil, ErrInvalid
	}
	if cfg.Volume == "" {
		cfg.Volume = "default"
	}
	if err := validateVolume(cfg.Volume); err != nil {
		return nil, err
	}
	switch cfg.Backend {
	case BackendLocal:
		if cfg.Local.Root == "" {
			return nil, errors.New("vfs: local root is required")
		}
		if cfg.Postgres.DB != nil || cfg.Postgres.Objects != nil {
			return nil, errors.New("vfs: postgres config supplied for local backend")
		}
		return openLocal(cfg.Local)
	case BackendPostgres:
		if cfg.Local.Root != "" {
			return nil, errors.New("vfs: local config supplied for postgres backend")
		}
		if cfg.Postgres.DB == nil || cfg.Postgres.Objects == nil {
			return nil, errors.New("vfs: postgres DB and Objects are required")
		}
		return openPostgres(ctx, cfg)
	default:
		return nil, errors.New("vfs: unknown backend " + string(cfg.Backend))
	}
}
