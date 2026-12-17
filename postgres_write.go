package vfs

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"sync"
	"time"
)

type pgWriteFile struct {
	mu               sync.Mutex
	file             *os.File
	fs               *pgFS
	path             string
	perm             fs.FileMode
	expectedGen      int64
	expectedInode    string
	expectedHash     string
	unexpectedHashes []string
	resource         string
	token            string
	ctx              context.Context
	lastRenew        time.Time
	inlineData       []byte
	exclusive        bool
	closed           bool
}

func (f *pgFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return f.WriteFileContext(context.Background(), name, data, perm)
}

func (f *pgFS) WriteFileContext(ctx context.Context, name string, data []byte, perm fs.FileMode) error {
	if ctx == nil {
		return pathError("write", name, ErrInvalid)
	}
	return f.writeFile(ctx, name, "", data, perm)
}

func (f *pgFS) WriteFileIfHash(name, expectedHash string, data []byte, perm fs.FileMode) error {
	if !validSHA256(expectedHash) {
		return pathError("write", name, ErrInvalid)
	}
	return f.writeFile(context.Background(), name, expectedHash, data, perm)
}

func (f *pgFS) writeFile(ctx context.Context, name, expectedHash string, data []byte, perm fs.FileMode) error {
	file, err := f.stage(ctx, name, perm, -1, expectedHash, nil)
	if err != nil {
		return err
	}
	if len(data) <= f.inlineMax {
		file.(*pgWriteFile).inlineData = data
	}
	return f.publishStaged(file, name, data)
}

// publishStaged writes the whole payload into a staged handle and publishes
// it. A failed write discards the staged content instead of publishing it.
func (f *pgFS) publishStaged(file StagedFile, name string, data []byte) error {
	if _, err := file.Write(data); err != nil {
		// A failed write must never publish the staged bytes.
		_ = file.Abort()
		return pathError("write", name, err)
	}
	return pathError("write", name, file.Close())
}

// CreateContext opens a staged write handle bound to ctx. The staged content
// becomes visible only when Close succeeds; Abort discards it.
func (f *pgFS) CreateContext(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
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
	perm := options.Perm
	if perm == 0 {
		perm = 0o666
	}
	return f.stage(ctx, name, perm, -2, options.ExpectedHash, options.UnexpectedHashes)
}

func (f *pgFS) stage(ctx context.Context, name string, perm fs.FileMode, expectedGen int64, expectedHash string, unexpectedHashes []string) (StagedFile, error) {
	if err := f.ready(); err != nil {
		return nil, pathError("create", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create", name, ErrIsDir)
	}
	parent, _ := parentOf(clean)
	if err := f.mkdirAll(ctx, parent, 0o755); err != nil {
		return nil, err
	}
	resource := "path:" + clean
	token, err := f.acquireLease(ctx, resource)
	if err != nil {
		return nil, pathError("create", name, err)
	}
	success := false
	defer func() {
		if !success {
			f.releaseLease(resource, token)
		}
	}()
	expectedInode := ""
	inode, err := f.resolve(ctx, f.db, clean)
	if err == nil {
		expectedInode = inode.id
		if inode.kind == "dir" {
			return nil, pathError("create", name, ErrIsDir)
		}
		perm = inode.mode.Perm()
		if expectedGen == -2 {
			expectedGen = inode.generation
		}
	} else if errors.Is(err, ErrNotExist) {
		if expectedGen == -2 {
			expectedGen = 0
		}
	} else {
		return nil, pathError("create", name, err)
	}
	if expectedGen == -2 {
		expectedGen = -1
	}
	temp, err := os.CreateTemp("", "vfs-write-")
	if err != nil {
		return nil, pathError("create", name, err)
	}
	if err := temp.Chmod(perm); err != nil {
		temp.Close()
		os.Remove(temp.Name())
		return nil, pathError("create", name, err)
	}
	success = true
	return &pgWriteFile{
		file: temp, fs: f, path: clean, perm: perm, expectedGen: expectedGen, expectedInode: expectedInode, ctx: ctx,
		expectedHash: expectedHash, unexpectedHashes: append([]string(nil), unexpectedHashes...),
		resource: resource, token: token, lastRenew: time.Now(),
	}, nil
}

// createExclusive reserves the target name with an empty placeholder inode
// and stages the content beside it. The placeholder keeps the name reserved
// and stays empty until the staged content is published.
func (f *pgFS) createExclusive(ctx context.Context, name string, options WriteOptions) (StagedFile, error) {
	if err := contextError(ctx); err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	if err := f.ready(); err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return nil, err
	}
	if clean == "/" {
		return nil, pathError("create_exclusive", name, ErrExist)
	}
	parent, _ := parentOf(clean)
	if err := f.mkdirAll(ctx, parent, 0o755); err != nil {
		return nil, err
	}
	if _, err := f.resolve(ctx, f.db, clean); err == nil {
		return nil, pathError("create_exclusive", name, ErrExist)
	} else if !errors.Is(err, ErrNotExist) {
		return nil, pathError("create_exclusive", name, err)
	}
	perm := options.Perm
	if perm == 0 {
		perm = 0o666
	}
	resource := "path:" + clean
	token, err := f.acquireLease(ctx, resource)
	if err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	success := false
	var exclusiveInodeID string
	defer func() {
		if success {
			return
		}
		if exclusiveInodeID != "" {
			_ = f.discardExclusiveInode(context.Background(), clean, exclusiveInodeID)
		}
		f.releaseLease(resource, token)
	}()
	err = f.withTreeTx(ctx, func(tx *sql.Tx) error {
		if _, err := f.resolve(ctx, tx, clean); err == nil {
			return ErrExist
		} else if !errors.Is(err, ErrNotExist) {
			return err
		}
		inodeID, err := newID("ino")
		if err != nil {
			return err
		}
		exclusiveInodeID = inodeID
		blobID, err := newID("blob")
		if err != nil {
			return err
		}
		parentInode, err := f.resolve(ctx, tx, parent)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_blobs (volume, id, kind, state, owner_token, data, size, sha256)
			VALUES ($1, $2, 'inline', 'ready', '', $3, 0, $4)`, f.volume, blobID, []byte{}, emptySHA256); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_inodes
			(volume, id, kind, blob_id, generation, mode, size, mod_time)
			VALUES ($1, $2, 'file', $3, 1, $4, 0, now())`, f.volume, inodeID, blobID, int64(perm)); err != nil {
			return err
		}
		_, name := parentOf(clean)
		_, err = tx.ExecContext(ctx, `INSERT INTO vfs_dentries (volume, parent, name, child)
			VALUES ($1, $2, $3, $4)`, f.volume, parentInode.id, name, inodeID)
		return err
	})
	if err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	temp, err := os.CreateTemp("", "vfs-write-")
	if err != nil {
		return nil, pathError("create_exclusive", name, err)
	}
	if err := temp.Chmod(perm); err != nil {
		temp.Close()
		os.Remove(temp.Name())
		return nil, pathError("create_exclusive", name, err)
	}
	success = true
	return &pgWriteFile{
		file: temp, fs: f, path: clean, perm: perm, expectedGen: 1, expectedInode: exclusiveInodeID, ctx: ctx,
		resource: resource, token: token, lastRenew: time.Now(), exclusive: true,
	}, nil
}

func (f *pgWriteFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	if err := f.renew(); err != nil {
		return 0, err
	}
	return f.file.Write(p)
}

func (f *pgWriteFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return 0, err
	}
	if err := f.renew(); err != nil {
		return 0, err
	}
	return f.file.WriteAt(p, off)
}

func (f *pgWriteFile) Read(p []byte) (int, error)              { return f.file.Read(p) }
func (f *pgWriteFile) ReadAt(p []byte, off int64) (int, error) { return f.file.ReadAt(p, off) }
func (f *pgWriteFile) Seek(offset int64, whence int) (int64, error) {
	return f.file.Seek(offset, whence)
}

func (f *pgWriteFile) Stat() (fs.FileInfo, error) {
	info, err := f.file.Stat()
	if err != nil {
		return nil, err
	}
	_, name := parentOf(f.path)
	return fileInfo{name: name, size: info.Size(), mode: info.Mode(), modTime: info.ModTime()}, nil
}

func (f *pgWriteFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return fs.ErrClosed
	}
	if err := contextError(f.ctx); err != nil {
		return err
	}
	if err := f.renew(); err != nil {
		return err
	}
	return f.file.Sync()
}

func (f *pgWriteFile) renew() error {
	if f.closed {
		return fs.ErrClosed
	}
	if time.Since(f.lastRenew) < f.fs.leaseTTL/3 {
		return nil
	}
	if err := f.fs.renewLease(f.ctx, f.resource, f.token); err != nil {
		return err
	}
	f.lastRenew = time.Now()
	return nil
}

// Close publishes the staged content. A cancelled handle context or any
// failed publish discards the staged content instead of publishing a partial
// file, and releases the placeholder of an exclusive create.
func (f *pgWriteFile) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer os.Remove(f.file.Name())
	defer f.fs.releaseLease(f.resource, f.token)
	if err := contextError(f.ctx); err != nil {
		f.file.Close()
		f.discardExclusive()
		return err
	}
	err := f.fs.withLease(f.ctx, f.resource, f.token, func(ctx context.Context) error {
		if err := contextError(ctx); err != nil {
			f.file.Close()
			return err
		}
		if err := f.file.Sync(); err != nil {
			f.file.Close()
			return err
		}
		if err := f.file.Close(); err != nil {
			return err
		}
		return f.fs.publish(ctx, f.file.Name(), f.path, f.perm, f.expectedGen, f.expectedInode, f.expectedHash, f.unexpectedHashes, f.resource, f.token, f.inlineData)
	})
	if err != nil {
		f.discardExclusive()
	}
	return err
}

// Abort discards the staged content without publishing it. It is idempotent
// and a no-op after Close.
func (f *pgWriteFile) Abort() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	defer os.Remove(f.file.Name())
	defer f.fs.releaseLease(f.resource, f.token)
	f.file.Close()
	f.discardExclusive()
	return nil
}

// discardExclusive removes the placeholder inode of an exclusive create when
// the staged content was not published.
func (f *pgWriteFile) discardExclusive() {
	if !f.exclusive {
		return
	}
	_ = f.fs.discardExclusiveInode(context.Background(), f.path, f.expectedInode)
}

// discardExclusiveInode removes the placeholder inode created by an exclusive
// create. It leaves the tree untouched when the inode no longer belongs to
// that create.
func (f *pgFS) discardExclusiveInode(ctx context.Context, clean, inodeID string) error {
	if inodeID == "" {
		return nil
	}
	return f.withTreeTx(ctx, func(tx *sql.Tx) error {
		current, err := f.resolve(ctx, tx, clean)
		if errors.Is(err, ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.id != inodeID || current.generation != 1 || current.size != 0 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM vfs_dentries WHERE volume = $1 AND child = $2`,
			f.volume, current.id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM vfs_inodes WHERE volume = $1 AND id = $2`,
			f.volume, current.id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM vfs_blobs WHERE volume = $1 AND id = $2 AND state = 'ready'`,
			f.volume, current.blobID)
		return err
	})
}

func (f *pgFS) withLease(ctx context.Context, resource, token string, work func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		interval := f.leaseTTL / 3
		if interval < 20*time.Millisecond {
			interval = 20 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				done <- nil
				return
			case <-ticker.C:
				if err := f.renewLease(ctx, resource, token); err != nil {
					done <- err
					cancel()
					return
				}
			}
		}
	}()
	err := work(ctx)
	cancel()
	heartbeatErr := <-done
	if err != nil && heartbeatErr != nil {
		return heartbeatErr
	}
	return err
}

func (f *pgFS) renewLease(ctx context.Context, resource, token string) error {
	result, err := f.db.ExecContext(ctx, `UPDATE vfs_leases SET expires_at = now() + make_interval(secs => $3)
		WHERE volume = $1 AND resource = $2 AND token = $4 AND expires_at > now()`,
		f.volume, resource, f.leaseTTL.Seconds(), token)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (f *pgFS) acquireLease(ctx context.Context, resource string) (string, error) {
	token, err := newID("lease")
	if err != nil {
		return "", err
	}
	result, err := f.db.ExecContext(ctx, `INSERT INTO vfs_leases (volume, resource, token, expires_at)
		VALUES ($1, $2, $3, now() + make_interval(secs => $4))
		ON CONFLICT (volume, resource) DO UPDATE SET token = EXCLUDED.token, expires_at = EXCLUDED.expires_at
		WHERE vfs_leases.expires_at <= now()`, f.volume, resource, token, f.leaseTTL.Seconds())
	if err != nil {
		return "", err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return "", conflict("lease", resource, "another writer holds the file")
	}
	return token, nil
}

func (f *pgFS) releaseLease(resource, token string) {
	_, _ = f.db.Exec(`DELETE FROM vfs_leases WHERE volume = $1 AND resource = $2 AND token = $3`, f.volume, resource, token)
}

func (f *pgFS) prepareBlob(ctx context.Context, tempPath string, inlineData []byte, token string) (pgBlob, error) {
	file, err := os.Open(tempPath)
	if err != nil {
		return pgBlob{}, err
	}
	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return pgBlob{}, err
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		file.Close()
		return pgBlob{}, err
	}
	id, err := newID("blob")
	if err != nil {
		file.Close()
		return pgBlob{}, err
	}
	blob := pgBlob{id: id, size: stat.Size(), sha256: "sha256:" + hex.EncodeToString(hash.Sum(nil))}
	if blob.size <= int64(f.inlineMax) {
		blob.kind = "inline"
		if inlineData != nil && int64(len(inlineData)) == blob.size {
			blob.data = inlineData
			file.Close()
			return blob, nil
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			file.Close()
			return pgBlob{}, err
		}
		blob.data, err = io.ReadAll(file)
		file.Close()
		return blob, err
	}
	blob.kind = "object"
	blob.objectKey = "vfs/" + f.volume + "/" + blob.id
	if _, err := f.db.ExecContext(ctx, `INSERT INTO vfs_blobs (volume, id, kind, state, owner_token, object_key, size, sha256)
		VALUES ($1, $2, 'object', 'uploading', $3, $4, $5, $6)`, f.volume, blob.id, token, blob.objectKey, blob.size, blob.sha256); err != nil {
		file.Close()
		return pgBlob{}, err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		file.Close()
		return pgBlob{}, err
	}
	err = f.objects.Put(ctx, blob.objectKey, file, blob.size, hex.EncodeToString(hash.Sum(nil)))
	closeErr := file.Close()
	if err != nil {
		return pgBlob{}, err
	}
	return blob, closeErr
}

func (f *pgFS) publish(ctx context.Context, tempPath, clean string, perm fs.FileMode, expectedGen int64, expectedInode, expectedHash string, unexpectedHashes []string, resource, token string, inlineData []byte) error {
	blob, err := f.prepareBlob(ctx, tempPath, inlineData, token)
	if err != nil {
		return pathError("write", clean, err)
	}
	structural := expectedInode == ""
	return pathError("write", clean, f.withTx(ctx, structural, func(tx *sql.Tx) error {
		var expires time.Time
		err := tx.QueryRowContext(ctx, `SELECT expires_at FROM vfs_leases
			WHERE volume = $1 AND resource = $2 AND token = $3 FOR UPDATE`, f.volume, resource, token).Scan(&expires)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		if !expires.After(time.Now()) {
			return ErrLeaseLost
		}
		current, err := f.resolve(ctx, tx, clean)
		if err != nil && !errors.Is(err, ErrNotExist) {
			return err
		}
		exists := err == nil
		if !structural && !exists {
			return ErrConflict
		}
		if exists && !structural {
			if current.id != expectedInode {
				return ErrConflict
			}
			if _, err := tx.ExecContext(ctx, `SELECT parent FROM vfs_dentries
				WHERE volume = $1 AND child = $2 FOR UPDATE`, f.volume, current.id); err != nil {
				return err
			}
			still, err := f.resolve(ctx, tx, clean)
			if err != nil || still.id != current.id {
				return ErrConflict
			}
			current = still
		}
		if expectedGen == 0 && exists || expectedGen > 0 && (!exists || current.generation != expectedGen) {
			return ErrConflict
		}
		if expectedHash != "" {
			if !exists {
				return ErrNotExist
			}
			currentBlob, err := f.blob(ctx, tx, current.blobID)
			if err != nil {
				return err
			}
			if currentBlob.sha256 != expectedHash {
				return ErrConflict
			}
		}
		if len(unexpectedHashes) != 0 && exists {
			currentBlob, err := f.blob(ctx, tx, current.blobID)
			if err != nil {
				return err
			}
			if containsHash(unexpectedHashes, currentBlob.sha256) {
				return ErrConflict
			}
		}
		if blob.kind == "inline" {
			if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_blobs (volume, id, kind, state, owner_token, data, size, sha256)
				VALUES ($1, $2, 'inline', 'ready', '', $3, $4, $5)`, f.volume, blob.id, blob.data, blob.size, blob.sha256); err != nil {
				return err
			}
		} else {
			result, err := tx.ExecContext(ctx, `UPDATE vfs_blobs SET state = 'ready', owner_token = ''
				WHERE volume = $1 AND id = $2 AND state = 'uploading' AND owner_token = $3`, f.volume, blob.id, token)
			if err != nil {
				return err
			}
			if n, _ := result.RowsAffected(); n != 1 {
				return ErrLeaseLost
			}
		}
		if exists {
			_, err = tx.ExecContext(ctx, `UPDATE vfs_inodes SET blob_id = $3, generation = generation + 1,
				size = $4, mod_time = now() WHERE volume = $1 AND id = $2`, f.volume, current.id, blob.id, blob.size)
			return err
		}
		parent, _ := parentOf(clean)
		parentInode, err := f.resolve(ctx, tx, parent)
		if err != nil {
			return err
		}
		inodeID, err := newID("ino")
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO vfs_inodes
			(volume, id, kind, blob_id, generation, mode, size, mod_time)
			VALUES ($1, $2, 'file', $3, 1, $4, $5, now())`, f.volume, inodeID, blob.id, int64(perm), blob.size); err != nil {
			return err
		}
		_, name := parentOf(clean)
		_, err = tx.ExecContext(ctx, `INSERT INTO vfs_dentries (volume, parent, name, child)
			VALUES ($1, $2, $3, $4)`, f.volume, parentInode.id, name, inodeID)
		return err
	}))
}
