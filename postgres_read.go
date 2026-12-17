package vfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"sync"
	"time"
)

const emptySHA256 = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
const remoteReadAhead = 256 * 1024

func (f *pgFS) Open(name string) (File, error) {
	return f.openRead(context.Background(), name)
}

// OpenContext opens a read handle bound to ctx. Cancelling ctx aborts an
// in-flight download and makes later reads fail with the context error.
func (f *pgFS) OpenContext(ctx context.Context, name string) (File, error) {
	if ctx == nil {
		return nil, pathError("open", name, ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, pathError("open", name, err)
	}
	return f.openRead(ctx, name)
}

func (f *pgFS) openRead(ctx context.Context, name string) (File, error) {
	if err := f.ready(); err != nil {
		return nil, pathError("open", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	inode, err := f.resolve(ctx, f.db, clean)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if inode.kind == "dir" {
		return nil, pathError("open", name, ErrIsDir)
	}
	blob, err := f.blob(ctx, f.db, inode.blobID)
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if blob.kind == "inline" {
		return &memReadFile{data: blob.data, reader: bytes.NewReader(blob.data), info: inode.info(clean), ctx: ctx}, nil
	}
	token, err := newID("pin")
	if err != nil {
		return nil, err
	}
	result, err := f.db.ExecContext(ctx, `WITH locked_blob AS (
			SELECT id FROM vfs_blobs WHERE volume = $1 AND id = $2 AND state = 'ready' FOR SHARE
		)
		INSERT INTO vfs_pins (volume, blob_id, token, expires_at)
		SELECT $1, $2, $3, now() + make_interval(secs => $5) FROM locked_blob b
		WHERE EXISTS (
			SELECT 1 FROM vfs_inodes i
			WHERE i.volume = $1 AND i.id = $4 AND i.blob_id = b.id
		)`, f.volume, blob.id, token, inode.id, f.leaseTTL.Seconds())
	if err != nil {
		return nil, pathError("open", name, err)
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return nil, pathError("open", name, ErrNotExist)
	}
	if !f.registerPin(token, blob.id) {
		f.discardPin(token)
		return nil, pathError("open", name, ErrClosed)
	}
	return &remoteReadFile{fs: f, ctx: ctx, key: blob.objectKey, info: inode.info(clean), size: blob.size, token: token}, nil
}

func (f *pgFS) ReadFile(name string) ([]byte, error) {
	return f.ReadFileContext(context.Background(), name)
}

func (f *pgFS) ReadFileContext(ctx context.Context, name string) ([]byte, error) {
	if ctx == nil {
		return nil, pathError("read", name, ErrInvalid)
	}
	file, err := f.openRead(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = file.Close()
		return nil, pathError("read", name, err)
	}
	var data []byte
	var readErr error
	switch opened := file.(type) {
	case *memReadFile:
		data = opened.data
	case *remoteReadFile:
		if opened.size > int64(int(^uint(0)>>1)) {
			readErr = ErrInvalid
		} else {
			data = make([]byte, opened.size)
			_, readErr = io.ReadFull(opened, data)
		}
	default:
		data, readErr = io.ReadAll(file)
	}
	closeErr := file.Close()
	if readErr != nil {
		return nil, pathError("read", name, readErr)
	}
	return data, pathError("read", name, closeErr)
}

type memReadFile struct {
	mu     sync.Mutex
	data   []byte
	reader *bytes.Reader
	info   fs.FileInfo
	ctx    context.Context
	closed bool
}

func (f *memReadFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	return f.reader.Read(p)
}

func (f *memReadFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	return f.reader.ReadAt(p, off)
}

func (f *memReadFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	return f.reader.Seek(offset, whence)
}

func (f *memReadFile) Stat() (fs.FileInfo, error)         { return f.info, nil }
func (f *memReadFile) Write([]byte) (int, error)          { return 0, ErrReadOnly }
func (f *memReadFile) WriteAt([]byte, int64) (int, error) { return 0, ErrReadOnly }
func (f *memReadFile) Sync() error                        { return nil }
func (f *memReadFile) Close() error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

type remoteReadFile struct {
	mu          sync.Mutex
	fs          *pgFS
	ctx         context.Context
	key         string
	info        fs.FileInfo
	size        int64
	token       string
	offset      int64
	reader      io.ReadCloser
	readAtData  []byte
	readAtStart int64
	readAtNext  int64
	readAtSeen  bool
	closed      bool
}

func (f *remoteReadFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := f.operationContext().Err(); err != nil {
		return 0, err
	}
	if f.offset >= f.size {
		return 0, io.EOF
	}
	if f.reader == nil {
		reader, err := f.fs.objects.Get(f.operationContext(), f.key, f.offset, -1)
		if err != nil {
			return 0, err
		}
		f.reader = reader
	}
	n, err := f.reader.Read(p)
	f.offset += int64(n)
	return n, err
}

func (f *remoteReadFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off < 0 || off >= f.size {
		return 0, io.EOF
	}
	if err := f.operationContext().Err(); err != nil {
		return 0, err
	}
	cacheEnd := f.readAtStart + int64(len(f.readAtData))
	if off >= f.readAtStart && off+int64(len(p)) <= cacheEnd {
		n := copy(p, f.readAtData[off-f.readAtStart:])
		f.readAtNext = off + int64(n)
		f.readAtSeen = true
		return n, nil
	}
	sequential := f.readAtSeen && off == f.readAtNext
	if sequential && len(p) < remoteReadAhead {
		if err := f.prefetchReadAt(off); err != nil {
			return 0, err
		}
		n := copy(p, f.readAtData)
		f.readAtNext = off + int64(n)
		if n != len(p) {
			return n, io.EOF
		}
		return n, nil
	}
	n, err := f.readRemoteRange(p, off)
	f.readAtNext = off + int64(n)
	f.readAtSeen = true
	return n, err
}

func (f *remoteReadFile) prefetchReadAt(off int64) error {
	length := int64(remoteReadAhead)
	if remaining := f.size - off; remaining < length {
		length = remaining
	}
	data := make([]byte, length)
	n, err := f.readRemoteRange(data, off)
	if err != nil {
		return err
	}
	f.readAtData = data[:n]
	f.readAtStart = off
	return nil
}

func (f *remoteReadFile) readRemoteRange(p []byte, off int64) (int, error) {
	reader, err := f.fs.objects.Get(f.operationContext(), f.key, off, int64(len(p)))
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	n, err := io.ReadFull(reader, p)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.EOF
	}
	return n, err
}

func (f *remoteReadFile) operationContext() context.Context {
	if f.ctx == nil {
		return context.Background()
	}
	return f.ctx
}

func (f *remoteReadFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = f.offset + offset
	case io.SeekEnd:
		next = f.size + offset
	default:
		return f.offset, ErrInvalid
	}
	if next < 0 {
		return f.offset, ErrInvalid
	}
	if f.reader != nil {
		if err := f.reader.Close(); err != nil {
			return f.offset, err
		}
		f.reader = nil
	}
	f.offset = next
	return next, nil
}

func (f *remoteReadFile) Stat() (fs.FileInfo, error)         { return f.info, nil }
func (f *remoteReadFile) Write([]byte) (int, error)          { return 0, ErrReadOnly }
func (f *remoteReadFile) WriteAt([]byte, int64) (int, error) { return 0, ErrReadOnly }
func (f *remoteReadFile) Sync() error                        { return nil }

func (f *remoteReadFile) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.readAtData = nil
	var err error
	if f.reader != nil {
		err = f.reader.Close()
	}
	f.mu.Unlock()
	f.fs.unpin(f.token)
	return err
}

func (f *pgFS) unpin(token string) {
	f.discardPin(token)
	f.handleMu.Lock()
	f.handles--
	idle := f.handles == 0 && f.closed.Load()
	f.handleMu.Unlock()
	if idle {
		_ = f.shutdownIfIdle()
	}
}

func (f *pgFS) pinHeartbeat() {
	defer f.wg.Done()
	interval := f.leaseTTL / 3
	if interval < 20*time.Millisecond {
		interval = 20 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			f.pins.Range(func(key, _ any) bool {
				token := key.(string)
				_, _ = f.db.Exec(`UPDATE vfs_pins SET expires_at = now() + make_interval(secs => $3)
					WHERE volume = $1 AND token = $2`, f.volume, token, f.leaseTTL.Seconds())
				return true
			})
		case <-f.done:
			return
		}
	}
}
