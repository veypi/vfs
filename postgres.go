package vfs

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type pgFS struct {
	db        *sql.DB
	objects   ObjectStore
	volume    string
	inlineMax int
	leaseTTL  time.Duration

	closed   atomic.Bool
	handleMu sync.Mutex
	handles  int
	shutdown bool
	pins     sync.Map
	done     chan struct{}
	wg       sync.WaitGroup
}

type pgInode struct {
	id         string
	kind       string
	blobID     string
	generation int64
	mode       fs.FileMode
	size       int64
	modTime    time.Time
}

type pgBlob struct {
	id        string
	kind      string
	data      []byte
	objectKey string
	size      int64
	sha256    string
}

type dbQuery interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func openPostgres(ctx context.Context, cfg Config) (FS, error) {
	inlineMax := cfg.Postgres.InlineMax
	if inlineMax == 0 {
		inlineMax = DefaultInlineMax
	}
	if inlineMax < 1 || inlineMax > 64*1024*1024 {
		return nil, errors.New("vfs: InlineMax must be between 1 and 67108864")
	}
	leaseTTL := cfg.Postgres.LeaseTTL
	if leaseTTL == 0 {
		leaseTTL = DefaultLeaseTTL
	}
	if leaseTTL < 100*time.Millisecond {
		return nil, errors.New("vfs: LeaseTTL must be at least 100ms")
	}
	if err := cfg.Postgres.DB.PingContext(ctx); err != nil {
		return nil, err
	}
	if err := ensurePostgresSchema(ctx, cfg.Postgres.DB); err != nil {
		return nil, err
	}
	f := &pgFS{
		db: cfg.Postgres.DB, objects: cfg.Postgres.Objects, volume: cfg.Volume,
		inlineMax: inlineMax, leaseTTL: leaseTTL, done: make(chan struct{}),
	}
	if err := f.ensureVolume(ctx); err != nil {
		return nil, err
	}
	f.wg.Add(1)
	go f.pinHeartbeat()
	return f, nil
}

func ensurePostgresSchema(ctx context.Context, db *sql.DB) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS vfs_volumes (
			id text PRIMARY KEY,
			created_at timestamptz NOT NULL DEFAULT now()
		)`,
		`CREATE TABLE IF NOT EXISTS vfs_inodes (
			volume text NOT NULL,
			id text NOT NULL,
			kind text NOT NULL,
			blob_id text,
			generation bigint NOT NULL,
			mode bigint NOT NULL,
			size bigint NOT NULL,
			mod_time timestamptz NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (volume, id)
		)`,
		`CREATE TABLE IF NOT EXISTS vfs_dentries (
			volume text NOT NULL,
			parent text NOT NULL,
			name text NOT NULL,
			child text NOT NULL,
			PRIMARY KEY (volume, parent, name),
			UNIQUE (volume, child)
		)`,
		`CREATE TABLE IF NOT EXISTS vfs_blobs (
			volume text NOT NULL,
			id text NOT NULL,
			kind text NOT NULL,
			state text NOT NULL,
			owner_token text NOT NULL,
			data bytea,
			object_key text,
			size bigint NOT NULL,
			sha256 text NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (volume, id)
		)`,
		`CREATE TABLE IF NOT EXISTS vfs_leases (
			volume text NOT NULL,
			resource text NOT NULL,
			token text NOT NULL,
			expires_at timestamptz NOT NULL,
			PRIMARY KEY (volume, resource),
			UNIQUE (volume, token)
		)`,
		`CREATE TABLE IF NOT EXISTS vfs_pins (
			volume text NOT NULL,
			blob_id text NOT NULL,
			token text NOT NULL,
			expires_at timestamptz NOT NULL,
			PRIMARY KEY (volume, token)
		)`,
		`CREATE INDEX IF NOT EXISTS vfs_dentries_parent_ix ON vfs_dentries (volume, parent)`,
		`CREATE INDEX IF NOT EXISTS vfs_inodes_blob_ix ON vfs_inodes (volume, blob_id)`,
		`CREATE INDEX IF NOT EXISTS vfs_blobs_created_ix ON vfs_blobs (created_at)`,
		`CREATE INDEX IF NOT EXISTS vfs_blobs_state_ix ON vfs_blobs (volume, state, created_at)`,
		`CREATE INDEX IF NOT EXISTS vfs_leases_expiry_ix ON vfs_leases (expires_at)`,
		`CREATE INDEX IF NOT EXISTS vfs_pins_blob_ix ON vfs_pins (volume, blob_id)`,
		`CREATE INDEX IF NOT EXISTS vfs_pins_expiry_ix ON vfs_pins (expires_at)`,
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func (f *pgFS) ensureVolume(ctx context.Context) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_volumes (id) VALUES ($1) ON CONFLICT (id) DO NOTHING`, f.volume); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_inodes
		(volume, id, kind, generation, mode, size, mod_time)
		VALUES ($1, 'root', 'dir', 0, $2, 0, now())
		ON CONFLICT (volume, id) DO NOTHING`, f.volume, int64(fs.ModeDir|0o755)); err != nil {
		return err
	}
	return tx.Commit()
}

func (f *pgFS) ready() error {
	if f.closed.Load() {
		return ErrClosed
	}
	return nil
}

func newID(prefix string) (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return prefix + "_" + hex.EncodeToString(value[:]), nil
}

func (f *pgFS) resolve(ctx context.Context, q dbQuery, clean string) (pgInode, error) {
	_, parts, err := cleanPath(clean)
	if err != nil {
		return pgInode{}, err
	}
	if len(parts) == 0 {
		return scanInode(q.QueryRowContext(ctx, `SELECT id, kind, COALESCE(blob_id, ''), generation, mode, size, mod_time
			FROM vfs_inodes WHERE volume = $1 AND id = 'root'`, f.volume))
	}
	row := q.QueryRowContext(ctx, `WITH RECURSIVE walk AS (
			SELECT 'root'::text AS child, 0 AS depth
			UNION ALL
			SELECT d.child, w.depth + 1
			FROM walk w
			JOIN vfs_dentries d ON d.volume = $1 AND d.parent = w.child
				AND d.name = ($2::text[])[w.depth + 1]
			WHERE w.depth < cardinality($2::text[])
		)
		SELECT i.id, i.kind, COALESCE(i.blob_id, ''), i.generation, i.mode, i.size, i.mod_time
		FROM walk w JOIN vfs_inodes i ON i.volume = $1 AND i.id = w.child
		WHERE w.depth = cardinality($2::text[])`, f.volume, parts)
	return scanInode(row)
}

type rowScanner interface{ Scan(dest ...any) error }

func scanInode(row rowScanner) (pgInode, error) {
	var inode pgInode
	var mode int
	err := row.Scan(&inode.id, &inode.kind, &inode.blobID, &inode.generation, &mode, &inode.size, &inode.modTime)
	inode.mode = fs.FileMode(mode)
	if errors.Is(err, sql.ErrNoRows) {
		return pgInode{}, ErrNotExist
	}
	return inode, err
}

func (f *pgFS) resolveReadDir(ctx context.Context, q dbQuery, clean string) (pgInode, bool, error) {
	_, parts, err := cleanPath(clean)
	if err != nil {
		return pgInode{}, false, err
	}
	var row *sql.Row
	if len(parts) == 0 {
		row = q.QueryRowContext(ctx, `SELECT id, kind, COALESCE(blob_id, ''), generation, mode, size, mod_time, `+readDirStatsColumns+`
			FROM vfs_inodes WHERE volume = $1 AND id = 'root'`, f.volume)
	} else {
		row = q.QueryRowContext(ctx, `WITH RECURSIVE walk AS (
				SELECT 'root'::text AS child, 0 AS depth
				UNION ALL
				SELECT d.child, w.depth + 1
				FROM walk w
				JOIN vfs_dentries d ON d.volume = $1 AND d.parent = w.child
					AND d.name = ($2::text[])[w.depth + 1]
				WHERE w.depth < cardinality($2::text[])
			)
			SELECT i.id, i.kind, COALESCE(i.blob_id, ''), i.generation, i.mode, i.size, i.mod_time, `+readDirStatsColumns+`
			FROM walk w JOIN vfs_inodes i ON i.volume = $1 AND i.id = w.child
			WHERE w.depth = cardinality($2::text[])`, f.volume, parts)
	}
	var inode pgInode
	var mode int
	var dentries readDirTableStats
	err = row.Scan(&inode.id, &inode.kind, &inode.blobID, &inode.generation, &mode, &inode.size, &inode.modTime,
		&dentries.rows, &dentries.modifications)
	inode.mode = fs.FileMode(mode)
	if errors.Is(err, sql.ErrNoRows) {
		return pgInode{}, false, ErrNotExist
	}
	return inode, readDirStatsStale(dentries), err
}

func (f *pgFS) blob(ctx context.Context, q dbQuery, id string) (pgBlob, error) {
	if id == "" {
		return pgBlob{kind: "inline", data: []byte{}, sha256: emptySHA256}, nil
	}
	var blob pgBlob
	err := q.QueryRowContext(ctx, `SELECT id, kind, COALESCE(data, ''), COALESCE(object_key, ''), size, sha256
		FROM vfs_blobs WHERE volume = $1 AND id = $2 AND state = 'ready'`, f.volume, id).Scan(
		&blob.id, &blob.kind, &blob.data, &blob.objectKey, &blob.size, &blob.sha256)
	if errors.Is(err, sql.ErrNoRows) {
		return pgBlob{}, ErrNotExist
	}
	return blob, err
}

func (i pgInode) info(clean string) fs.FileInfo {
	name := strings.TrimPrefix(clean, "/")
	if clean == "/" {
		name = "/"
	} else {
		_, name = parentOf(clean)
	}
	mode := i.mode
	if i.kind == "dir" {
		mode |= fs.ModeDir
	}
	return fileInfo{name: name, size: i.size, mode: mode, modTime: i.modTime, dir: i.kind == "dir"}
}

func (f *pgFS) Stat(name string) (fs.FileInfo, error) {
	if err := f.ready(); err != nil {
		return nil, pathError("stat", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	inode, err := f.resolve(context.Background(), f.db, clean)
	if err != nil {
		return nil, pathError("stat", name, err)
	}
	return inode.info(clean), nil
}

func (f *pgFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if err := f.ready(); err != nil {
		return nil, pathError("readdir", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	inode, stale, err := f.resolveReadDir(ctx, f.db, clean)
	if err != nil {
		return nil, pathError("readdir", name, err)
	}
	if inode.kind != "dir" {
		return nil, pathError("readdir", name, ErrNotDir)
	}
	if !stale {
		return f.readDirJoin(ctx, clean, inode.id)
	}
	return f.readDirBatch(ctx, clean, inode.id)
}

func (f *pgFS) readDirBatch(ctx context.Context, clean, directoryID string) ([]fs.DirEntry, error) {
	type child struct {
		name string
		id   string
	}
	rows, err := f.db.QueryContext(ctx, `SELECT name, child FROM vfs_dentries
		WHERE volume = $1 AND parent = $2 ORDER BY name`, f.volume, directoryID)
	if err != nil {
		return nil, pathError("readdir", clean, err)
	}
	var children []child
	for rows.Next() {
		var entry child
		if err := rows.Scan(&entry.name, &entry.id); err != nil {
			_ = rows.Close()
			return nil, pathError("readdir", clean, err)
		}
		children = append(children, entry)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, pathError("readdir", clean, err)
	}
	if err := rows.Close(); err != nil {
		return nil, pathError("readdir", clean, err)
	}
	if len(children) == 0 {
		return nil, nil
	}
	// Fetch inode metadata in a separate batch. A single join can repeatedly
	// scan the volume's inodes once per child while table statistics are stale.
	ids := make([]string, len(children))
	positions := make(map[string]int, len(children))
	for i, child := range children {
		ids[i] = child.id
		positions[child.id] = i
	}
	rows, err = f.db.QueryContext(ctx, `SELECT id, kind, mode, size, mod_time FROM vfs_inodes
		WHERE volume = $1 AND id = ANY($2::text[])`, f.volume, ids)
	if err != nil {
		return nil, pathError("readdir", clean, err)
	}
	defer rows.Close()
	entries := make([]fs.DirEntry, len(children))
	for rows.Next() {
		var id, kind string
		var mode int
		var info fileInfo
		if err := rows.Scan(&id, &kind, &mode, &info.size, &info.modTime); err != nil {
			return nil, pathError("readdir", clean, err)
		}
		position, ok := positions[id]
		if !ok {
			continue
		}
		info.name = children[position].name
		info.mode = fs.FileMode(mode)
		info.dir = kind == "dir"
		if info.dir {
			info.mode |= fs.ModeDir
		}
		entries[position] = dirEntry{info: info}
	}
	if err := rows.Err(); err != nil {
		return nil, pathError("readdir", clean, err)
	}
	result := entries[:0]
	for _, entry := range entries {
		if entry != nil {
			result = append(result, entry)
		}
	}
	return result, nil
}

func (f *pgFS) readDirJoin(ctx context.Context, clean, directoryID string) ([]fs.DirEntry, error) {
	rows, err := f.db.QueryContext(ctx, `SELECT d.name, i.kind, i.mode, i.size, i.mod_time
		FROM vfs_dentries d JOIN vfs_inodes i ON i.volume = d.volume AND i.id = d.child
		WHERE d.volume = $1 AND d.parent = $2 ORDER BY d.name`, f.volume, directoryID)
	if err != nil {
		return nil, pathError("readdir", clean, err)
	}
	defer rows.Close()
	var entries []fs.DirEntry
	for rows.Next() {
		var name, kind string
		var mode int
		var size int64
		var modTime time.Time
		if err := rows.Scan(&name, &kind, &mode, &size, &modTime); err != nil {
			return nil, pathError("readdir", clean, err)
		}
		entryMode := fs.FileMode(mode)
		if kind == "dir" {
			entryMode |= fs.ModeDir
		}
		entries = append(entries, dirEntry{info: fileInfo{
			name: name, size: size, mode: entryMode, modTime: modTime, dir: kind == "dir",
		}})
	}
	return entries, pathError("readdir", clean, rows.Err())
}

const readDirStatsColumns = `
	(SELECT reltuples FROM pg_class WHERE oid = 'vfs_dentries'::regclass),
	(SELECT pg_stat_get_mod_since_analyze('vfs_dentries'::regclass))`

type readDirTableStats struct {
	rows          float64
	modifications int64
}

func readDirStatsStale(dentries readDirTableStats) bool {
	return dentries.modifications >= 50 && float64(dentries.modifications) > dentries.rows*0.1
}

// queryReadDirStatsStale reports when directory changes have outpaced ANALYZE.
// Content-only inode updates do not affect the directory join's row estimates.
// The regular join is cheaper with fresh statistics; the batch fallback avoids
// repeated volume-only inode scans after bulk directory changes.
func queryReadDirStatsStale(ctx context.Context, db *sql.DB) (bool, error) {
	var dentries readDirTableStats
	err := db.QueryRowContext(ctx, `SELECT `+readDirStatsColumns).Scan(&dentries.rows, &dentries.modifications)
	if err != nil {
		return false, err
	}
	return readDirStatsStale(dentries), nil
}

func (f *pgFS) Close() error {
	f.closed.Store(true)
	return f.shutdownIfIdle()
}

func (f *pgFS) shutdownIfIdle() error {
	f.handleMu.Lock()
	if f.handles != 0 || f.shutdown {
		f.handleMu.Unlock()
		return nil
	}
	f.shutdown = true
	f.handleMu.Unlock()
	close(f.done)
	f.wg.Wait()
	var first error
	f.pins.Range(func(key, value any) bool {
		token := key.(string)
		if _, err := f.db.Exec(`DELETE FROM vfs_pins WHERE volume = $1 AND token = $2`, f.volume, token); err != nil && first == nil {
			first = err
		}
		f.pins.Delete(key)
		return true
	})
	return first
}

func (f *pgFS) registerPin(token, blobID string) bool {
	f.handleMu.Lock()
	defer f.handleMu.Unlock()
	if f.shutdown {
		return false
	}
	f.pins.Store(token, blobID)
	f.handles++
	return true
}

func (f *pgFS) discardPin(token string) {
	f.pins.Delete(token)
	_, _ = f.db.Exec(`DELETE FROM vfs_pins WHERE volume = $1 AND token = $2`, f.volume, token)
}
