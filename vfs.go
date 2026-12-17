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

// WriteOptions configures a staged write handle.
type WriteOptions struct {
	// Perm is the mode of the published file.
	Perm fs.FileMode
	// Exclusive requires the target not to exist. Creating an existing
	// target fails with ErrExist and nothing is staged.
	Exclusive bool
	// ExpectedHash publishes only when the current content of the target
	// matches the given hash. An empty value publishes unconditionally. A
	// mismatch fails with ErrConflict and leaves the current content
	// untouched.
	ExpectedHash string
	// UnexpectedHashes publishes only when the current content matches none of
	// these hashes. A missing target is allowed. It implements If-None-Match
	// without weakening the check to the initial request preflight.
	UnexpectedHashes []string
}

func validateWriteOptions(options WriteOptions) error {
	if options.ExpectedHash != "" && !validSHA256(options.ExpectedHash) {
		return ErrInvalid
	}
	for _, hash := range options.UnexpectedHashes {
		if !validSHA256(hash) {
			return ErrInvalid
		}
	}
	if options.Exclusive && (options.ExpectedHash != "" || len(options.UnexpectedHashes) != 0) {
		return ErrInvalid
	}
	if options.ExpectedHash != "" && len(options.UnexpectedHashes) != 0 {
		return ErrInvalid
	}
	return nil
}

func containsHash(hashes []string, current string) bool {
	for _, hash := range hashes {
		if hash == current {
			return true
		}
	}
	return false
}

// FS is the common local and distributed file-system contract.
//
// Paths are absolute virtual paths ("/a/b"); this is not a standard fs.FS
// (which requires unrooted names and directory-capable Open).
//
// Streaming contract:
//
//   - Read handles come from OpenContext. Reads are bound to the context: a
//     cancelled context aborts an in-flight transfer and later reads fail
//     with the context error.
//   - Write handles come from CreateContext. A handle stages its content out
//     of band, so no other reader observes a partially written file.
//   - Close publishes the staged content atomically. It fails without
//     publishing when the handle context is cancelled or when the publish
//     preconditions no longer hold.
//   - Abort discards the staged content without publishing it and releases
//     the handle's resources. It is idempotent and a no-op after Close.
//
// Every failure path leaves the previously published content in place.
type FS interface {
	Open(name string) (File, error)
	ReadDir(name string) ([]fs.DirEntry, error)
	Stat(name string) (fs.FileInfo, error)

	ReadFile(name string) ([]byte, error)
	// ReadFileContext reads a whole file and cancels database/object I/O when
	// ctx is done. Local disk system calls are checked before and after.
	ReadFileContext(ctx context.Context, name string) ([]byte, error)
	// OpenContext opens a read handle bound to ctx.
	OpenContext(ctx context.Context, name string) (File, error)
	// CreateContext opens a staged write handle bound to ctx. It is the only
	// staged-write entry: a caller that cannot finish must Abort instead of
	// Close, because Close publishes whatever was staged.
	//
	// ExpectedHash with a missing target fails with ErrNotExist, not
	// ErrConflict (same as WriteFileIfHash).
	CreateContext(ctx context.Context, name string, options WriteOptions) (StagedFile, error)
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
// returned for reading return ErrReadOnly from write methods. Staged write
// handles from CreateContext publish their contents on Close.
type File interface {
	fs.File
	io.Reader
	io.ReaderAt
	io.Writer
	io.WriterAt
	io.Seeker
	Sync() error
}

// StagedFile is a staged write handle. Close publishes the staged content and
// Abort discards it.
type StagedFile interface {
	File
	// Abort discards staged content without publishing it and releases the
	// handle's resources. It is idempotent and a no-op after Close.
	Abort() error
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
