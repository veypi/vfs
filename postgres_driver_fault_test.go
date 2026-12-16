package vfs

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
)

var errInjectedPostgres = errors.New("injected postgres failure")

type postgresFaultControl struct {
	failCommit    atomic.Bool
	commitArmed   atomic.Bool
	commitAfter   string
	failQuery     atomic.Bool
	queryContains string
}

type postgresFaultDriver struct {
	inner   driver.Driver
	control *postgresFaultControl
}

func (d *postgresFaultDriver) Open(name string) (driver.Conn, error) {
	connection, err := d.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &postgresFaultConn{Conn: connection, control: d.control}, nil
}

type postgresFaultConn struct {
	driver.Conn
	control *postgresFaultControl
}

func (c *postgresFaultConn) Begin() (driver.Tx, error) {
	transaction, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	return &postgresFaultTx{Tx: transaction, control: c.control}, nil
}

func (c *postgresFaultConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	begin, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return c.Begin()
	}
	transaction, err := begin.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &postgresFaultTx{Tx: transaction, control: c.control}, nil
}

func (c *postgresFaultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.control.commitAfter != "" && strings.Contains(query, c.control.commitAfter) {
		c.control.commitArmed.Store(true)
	}
	if strings.Contains(query, c.control.queryContains) && c.control.failQuery.CompareAndSwap(true, false) {
		return nil, errInjectedPostgres
	}
	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return execer.ExecContext(ctx, query, args)
}

func (c *postgresFaultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.control.commitAfter != "" && strings.Contains(query, c.control.commitAfter) {
		c.control.commitArmed.Store(true)
	}
	if strings.Contains(query, c.control.queryContains) && c.control.failQuery.CompareAndSwap(true, false) {
		return nil, errInjectedPostgres
	}
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return queryer.QueryContext(ctx, query, args)
}

func (c *postgresFaultConn) Ping(ctx context.Context) error {
	if pinger, ok := c.Conn.(driver.Pinger); ok {
		return pinger.Ping(ctx)
	}
	return nil
}

func (c *postgresFaultConn) CheckNamedValue(value *driver.NamedValue) error {
	checker, ok := c.Conn.(driver.NamedValueChecker)
	if !ok {
		return driver.ErrSkip
	}
	return checker.CheckNamedValue(value)
}

type postgresFaultTx struct {
	driver.Tx
	control *postgresFaultControl
}

func (t *postgresFaultTx) Commit() error {
	if t.control.failCommit.Load() && t.control.commitArmed.CompareAndSwap(true, false) {
		_ = t.Tx.Rollback()
		return errInjectedPostgres
	}
	return t.Tx.Commit()
}

func TestPostgresCommitFailureCollectsUploadedBlob(t *testing.T) {
	filesystem, pg, control := openPostgresWithDriverFaults(t)
	data := bytes.Repeat([]byte("commit-failure"), 64)
	control.commitAfter = "INSERT INTO vfs_dentries"
	control.failCommit.Store(true)
	if err := filesystem.WriteFile("/commit", data, 0o600); !errors.Is(err, errInjectedPostgres) {
		t.Fatalf("commit failure = %v", err)
	}
	var inodes int
	if err := pg.db.QueryRow(`SELECT count(*) FROM vfs_inodes WHERE volume = $1 AND id <> 'root'`, pg.volume).Scan(&inodes); err != nil {
		t.Fatal(err)
	}
	if inodes != 0 {
		t.Fatalf("inodes after failed commit = %d", inodes)
	}
	if _, err := filesystem.ReadFile("/commit"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("read after failed commit = %v", err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("GC after failed commit = %d, %v", removed, err)
	}
}

func TestPostgresQueryFailureKeepsOldVersion(t *testing.T) {
	filesystem, pg, control := openPostgresWithDriverFaults(t)
	oldData := bytes.Repeat([]byte("old-version"), 64)
	newData := bytes.Repeat([]byte("new-version"), 64)
	if err := filesystem.WriteFile("/query", oldData, 0o600); err != nil {
		t.Fatal(err)
	}
	control.queryContains = "UPDATE vfs_inodes SET blob_id"
	control.failQuery.Store(true)
	if err := filesystem.WriteFile("/query", newData, 0o600); !errors.Is(err, errInjectedPostgres) {
		t.Fatalf("query failure = %v", err)
	}
	actual, err := filesystem.ReadFile("/query")
	if err != nil || !bytes.Equal(actual, oldData) {
		t.Fatalf("old version after failed update = %q, %v", actual, err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("GC after failed update = %d, %v", removed, err)
	}
	var key string
	if err := pg.db.QueryRow(`SELECT b.object_key FROM vfs_blobs b JOIN vfs_inodes i
		ON i.volume = b.volume AND i.blob_id = b.id WHERE b.volume = $1`, pg.volume).Scan(&key); err != nil {
		t.Fatal(err)
	}
	reader, err := pg.objects.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	actual, err = io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(actual, oldData) {
		t.Fatalf("old object after GC = %q, %v", actual, err)
	}
}

func openPostgresWithDriverFaults(t *testing.T) (FS, *pgFS, *postgresFaultControl) {
	t.Helper()
	dsn := postgresTestDSN(t)
	control := &postgresFaultControl{}
	id, err := newID("driver")
	if err != nil {
		t.Fatal(err)
	}
	sql.Register(id, &postgresFaultDriver{inner: stdlib.GetDefaultDriver(), control: control})
	db, err := sql.Open(id, dsn)
	if err != nil {
		t.Fatal(err)
	}
	volume, err := newID("fault")
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	filesystem, err := Open(context.Background(), Config{
		Backend: BackendPostgres, Volume: volume,
		Postgres: PostgresConfig{DB: db, Objects: NewMemoryObjectStore(), InlineMax: 64, LeaseTTL: 200 * time.Millisecond},
	})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	pg := filesystem.(*pgFS)
	t.Cleanup(func() {
		filesystem.Close()
		for _, table := range []string{"vfs_pins", "vfs_leases", "vfs_dentries", "vfs_inodes", "vfs_blobs"} {
			_, _ = db.Exec(`DELETE FROM `+table+` WHERE volume = $1`, volume)
		}
		_, _ = db.Exec(`DELETE FROM vfs_volumes WHERE id = $1`, volume)
		_ = db.Close()
	})
	return filesystem, pg, control
}

func postgresTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("VFS_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("VFS_TEST_PG_DSN is not set")
	}
	return dsn
}
