package vfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type blockingPutStore struct {
	base    *MemoryObjectStore
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingPutStore() *blockingPutStore {
	return &blockingPutStore{base: NewMemoryObjectStore(), started: make(chan struct{}), release: make(chan struct{})}
}

func (s *blockingPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error {
	s.once.Do(func() { close(s.started) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return s.base.Put(ctx, key, body, size, sha256Hex)
	}
}

func (s *blockingPutStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	return s.base.Get(ctx, key, offset, length)
}

func (s *blockingPutStore) Delete(ctx context.Context, key string) error {
	return s.base.Delete(ctx, key)
}

func TestPostgresExclusiveCreateTempFailureDiscardsPlaceholder(t *testing.T) {
	filesystem := openTestPostgres(t)
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	handle, err := filesystem.CreateContext(context.Background(), "/exclusive", WriteOptions{Exclusive: true})
	if handle != nil {
		_ = handle.Abort()
	}
	if err == nil {
		t.Fatal("CreateContext succeeded with an invalid TMPDIR")
	}
	if _, err := filesystem.Stat("/exclusive"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("placeholder after CreateTemp failure = %v, want not-exist", err)
	}

	// The same exclusive create must be immediately retryable.
	t.Setenv("TMPDIR", "")
	handle, err = filesystem.CreateContext(context.Background(), "/exclusive", WriteOptions{Exclusive: true})
	if err != nil {
		t.Fatalf("retry after CreateTemp failure = %v", err)
	}
	if err := handle.Abort(); err != nil {
		t.Fatal(err)
	}
}

func TestPostgresSlowUploadKeepsLeaseAndSkipsGC(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	store := newBlockingPutStore()
	pg.objects = store
	data := bytes.Repeat([]byte("slow-upload"), 64)
	result := make(chan error, 1)
	go func() { result <- filesystem.WriteFile("/slow", data, 0o600) }()
	waitFaultSignal(t, store.started)
	timer := time.NewTimer(3 * pg.leaseTTL)
	defer timer.Stop()
	select {
	case <-timer.C:
		removed, err := filesystem.CollectGarbage(context.Background(), 0)
		if err != nil || removed != 0 {
			t.Fatalf("GC during active upload = %d, %v", removed, err)
		}
	case err := <-result:
		t.Fatalf("upload finished before test released it: %v", err)
	}
	close(store.release)
	if err := <-result; err != nil {
		t.Fatalf("slow upload = %v", err)
	}
	actual, err := filesystem.ReadFile("/slow")
	if err != nil || !bytes.Equal(actual, data) {
		t.Fatalf("slow upload read = %q, %v", actual, err)
	}
}

func TestPostgresLostLeaseCancelsUploadAndCollectsPending(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	store := newBlockingPutStore()
	pg.objects = store
	t.Cleanup(func() {
		select {
		case <-store.release:
		default:
			close(store.release)
		}
	})
	data := bytes.Repeat([]byte("cancel-upload"), 64)
	result := make(chan error, 1)
	go func() { result <- filesystem.WriteFile("/cancel", data, 0o600) }()
	waitFaultSignal(t, store.started)
	if _, err := pg.db.Exec(`DELETE FROM vfs_leases WHERE volume = $1 AND resource = $2`, pg.volume, "path:/cancel"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("upload after lease loss = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("upload was not cancelled after lease loss")
	}
	removed, err := filesystem.CollectGarbage(context.Background(), 0)
	if err != nil || removed != 1 {
		t.Fatalf("collect cancelled upload = %d, %v", removed, err)
	}
	var pending int
	if err := pg.db.QueryRow(`SELECT count(*) FROM vfs_blobs WHERE volume = $1 AND state = 'uploading'`, pg.volume).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending uploads = %d", pending)
	}
}

func TestPostgresWriteFileContextCancellation(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	store := newBlockingPutStore()
	pg.objects = store
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- filesystem.WriteFileContext(ctx, "/context-cancel", bytes.Repeat([]byte("cancel"), 64), 0o600)
	}()
	waitFaultSignal(t, store.started)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled upload = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("upload did not observe context cancellation")
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("collect context-cancelled upload = %d, %v", removed, err)
	}
}

type blockingGetStore struct {
	base    *MemoryObjectStore
	started chan struct{}
	once    sync.Once
}

func (s *blockingGetStore) Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error {
	return s.base.Put(ctx, key, body, size, sha256Hex)
}
func (s *blockingGetStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *blockingGetStore) Delete(ctx context.Context, key string) error {
	return s.base.Delete(ctx, key)
}

func TestPostgresReadFileContextCancellation(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	store := &blockingGetStore{base: NewMemoryObjectStore(), started: make(chan struct{})}
	pg.objects = store
	data := bytes.Repeat([]byte("read-cancel"), 64)
	if err := filesystem.WriteFile("/read-cancel", data, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := filesystem.ReadFileContext(ctx, "/read-cancel")
		result <- err
	}()
	waitFaultSignal(t, store.started)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled download = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("download did not observe context cancellation")
	}
	if err := filesystem.Remove("/read-cancel"); err != nil {
		t.Fatal(err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("collect after read cancellation = %d, %v", removed, err)
	}
}

type failDeleteStore struct {
	base     *MemoryObjectStore
	failNext bool
}

func (s *failDeleteStore) Put(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string) error {
	return s.base.Put(ctx, key, body, size, sha256Hex)
}
func (s *failDeleteStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	return s.base.Get(ctx, key, offset, length)
}
func (s *failDeleteStore) Delete(ctx context.Context, key string) error {
	if s.failNext {
		s.failNext = false
		return errors.New("injected object delete failure")
	}
	return s.base.Delete(ctx, key)
}

func TestPostgresGCRetryAndCrashRecovery(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	store := &failDeleteStore{base: NewMemoryObjectStore(), failNext: true}
	pg.objects = store
	data := bytes.Repeat([]byte("gc-retry"), 64)
	if err := filesystem.WriteFile("/garbage", data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Remove("/garbage"); err != nil {
		t.Fatal(err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err == nil || removed != 0 {
		t.Fatalf("first GC = %d, %v", removed, err)
	}
	var id, key, state string
	if err := pg.db.QueryRow(`SELECT id, object_key, state FROM vfs_blobs WHERE volume = $1`, pg.volume).Scan(&id, &key, &state); err != nil {
		t.Fatal(err)
	}
	if state != "ready" {
		t.Fatalf("state after delete failure = %q", state)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("retry GC = %d, %v", removed, err)
	}
	if _, err := store.Get(context.Background(), key, 0, -1); !errors.Is(err, ErrNotExist) {
		t.Fatalf("object after retry = %v", err)
	}

	if err := filesystem.WriteFile("/crash", data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Remove("/crash"); err != nil {
		t.Fatal(err)
	}
	if err := pg.db.QueryRow(`SELECT id, object_key FROM vfs_blobs WHERE volume = $1`, pg.volume).Scan(&id, &key); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.db.Exec(`UPDATE vfs_blobs SET state = 'deleting', owner_token = 'crashed' WHERE volume = $1 AND id = $2`, pg.volume, id); err != nil {
		t.Fatal(err)
	}
	if removed, err := filesystem.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("crash recovery GC = %d, %v", removed, err)
	}
}

func TestPostgresOpenRemoveGCConcurrency(t *testing.T) {
	filesystem := openTestPostgres(t)
	data := bytes.Repeat([]byte("open-race"), 64)
	for i := 0; i < 100; i++ {
		if err := filesystem.WriteFile("/race", data, 0o600); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		readResult := make(chan error, 1)
		mutateResult := make(chan error, 1)
		go func() {
			<-start
			opened, err := filesystem.Open("/race")
			if errors.Is(err, ErrNotExist) {
				readResult <- nil
				return
			}
			if err != nil {
				readResult <- err
				return
			}
			file := opened.(File)
			buffer := make([]byte, 8)
			_, err = file.ReadAt(buffer, 0)
			if err == nil && !bytes.Equal(buffer, data[:8]) {
				err = errors.New("old handle returned wrong content")
			}
			if closeErr := file.Close(); err == nil {
				err = closeErr
			}
			readResult <- err
		}()
		go func() {
			<-start
			if err := filesystem.Remove("/race"); err != nil {
				mutateResult <- err
				return
			}
			if _, err := filesystem.CollectGarbage(context.Background(), 0); err != nil {
				mutateResult <- err
				return
			}
			mutateResult <- filesystem.WriteFile("/race", data, 0o600)
		}()
		close(start)
		if err := <-readResult; err != nil {
			t.Fatalf("iteration %d read: %v", i, err)
		}
		if err := <-mutateResult; err != nil {
			t.Fatalf("iteration %d mutation: %v", i, err)
		}
	}
	actual, err := filesystem.ReadFile("/race")
	if err != nil || !bytes.Equal(actual, data) {
		t.Fatalf("final read = %q, %v", actual, err)
	}
}

func TestPostgresCloseKeepsOpenHandles(t *testing.T) {
	filesystem := openTestPostgres(t)
	pg := filesystem.(*pgFS)
	data := bytes.Repeat([]byte("open-after-close"), 64)
	if err := filesystem.WriteFile("/open", data, 0o600); err != nil {
		t.Fatal(err)
	}
	readHandle, err := filesystem.Open("/open")
	if err != nil {
		t.Fatal(err)
	}
	writeHandle, err := filesystem.CreateContext(context.Background(), "/pending", WriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeHandle.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := filesystem.Stat("/open"); !errors.Is(err, ErrClosed) {
		t.Fatalf("stat after close = %v", err)
	}
	second, err := Open(context.Background(), Config{
		Backend: BackendPostgres, Volume: pg.volume,
		Postgres: PostgresConfig{DB: pg.db, Objects: pg.objects, InlineMax: pg.inlineMax, LeaseTTL: pg.leaseTTL},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	buffer := make([]byte, 8)
	if _, err := readHandle.(File).ReadAt(buffer, 0); err != nil || !bytes.Equal(buffer, data[:8]) {
		t.Fatalf("old read after close = %q, %v", buffer, err)
	}
	if err := second.Remove("/open"); err != nil {
		t.Fatal(err)
	}
	if removed, err := second.CollectGarbage(context.Background(), 0); err != nil || removed != 0 {
		t.Fatalf("GC with old handle = %d, %v", removed, err)
	}
	if err := writeHandle.Close(); err != nil {
		t.Fatalf("old write close = %v", err)
	}
	if actual, err := second.ReadFile("/pending"); err != nil || !bytes.Equal(actual, data) {
		t.Fatalf("old write publication = %q, %v", actual, err)
	}
	if err := readHandle.Close(); err != nil {
		t.Fatal(err)
	}
	if removed, err := second.CollectGarbage(context.Background(), 0); err != nil || removed != 1 {
		t.Fatalf("GC after old handle close = %d, %v", removed, err)
	}
}

func waitFaultSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for object upload")
	}
}
