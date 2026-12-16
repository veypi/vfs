package vfs

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
)

func (f *pgFS) withTreeTx(ctx context.Context, work func(*sql.Tx) error) error {
	return f.withTx(ctx, true, work)
}

func (f *pgFS) withTx(ctx context.Context, lockTree bool, work func(*sql.Tx) error) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if lockTree {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "vfs-tree:"+f.volume); err != nil {
			return err
		}
	}
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (f *pgFS) MkdirAll(name string, perm fs.FileMode) error {
	return f.mkdirAll(context.Background(), name, perm)
}

func (f *pgFS) mkdirAll(ctx context.Context, name string, perm fs.FileMode) error {
	if err := f.ready(); err != nil {
		return pathError("mkdir", name, err)
	}
	clean, parts, err := cleanPath(name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return nil
	}
	inode, resolveErr := f.resolve(ctx, f.db, clean)
	if resolveErr == nil {
		if inode.kind != "dir" {
			return pathError("mkdir", name, ErrNotDir)
		}
		return nil
	}
	if !errors.Is(resolveErr, ErrNotExist) {
		return pathError("mkdir", name, resolveErr)
	}
	err = f.withTreeTx(ctx, func(tx *sql.Tx) error {
		parent := "root"
		for _, part := range parts {
			var child, kind string
			err := tx.QueryRowContext(ctx, `SELECT d.child, i.kind FROM vfs_dentries d
				JOIN vfs_inodes i ON i.volume = d.volume AND i.id = d.child
				WHERE d.volume = $1 AND d.parent = $2 AND d.name = $3`, f.volume, parent, part).Scan(&child, &kind)
			if errors.Is(err, sql.ErrNoRows) {
				child, err = newID("ino")
				if err != nil {
					return err
				}
				if _, err = tx.ExecContext(ctx, `INSERT INTO vfs_inodes
					(volume, id, kind, generation, mode, size, mod_time)
					VALUES ($1, $2, 'dir', 0, $3, 0, now())`, f.volume, child, int64(perm)); err != nil {
					return err
				}
				if _, err = tx.ExecContext(ctx, `INSERT INTO vfs_dentries (volume, parent, name, child)
					VALUES ($1, $2, $3, $4)`, f.volume, parent, part, child); err != nil {
					return err
				}
				parent = child
				continue
			}
			if err != nil {
				return err
			}
			if kind != "dir" {
				return ErrNotDir
			}
			parent = child
		}
		return nil
	})
	return pathError("mkdir", name, err)
}

func (f *pgFS) Remove(name string) error {
	return f.remove(name, false)
}

func (f *pgFS) RemoveAll(name string) error {
	return f.remove(name, true)
}

func (f *pgFS) remove(name string, all bool) error {
	if err := f.ready(); err != nil {
		return pathError("remove", name, err)
	}
	clean, _, err := cleanPath(name)
	if err != nil {
		return err
	}
	if clean == "/" {
		return pathError("remove", name, ErrInvalid)
	}
	err = f.withTreeTx(context.Background(), func(tx *sql.Tx) error {
		ctx := context.Background()
		inode, err := f.resolve(ctx, tx, clean)
		if errors.Is(err, ErrNotExist) && all {
			return nil
		}
		if err != nil {
			return err
		}
		if !all && inode.kind == "dir" {
			var count int
			if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM vfs_dentries WHERE volume = $1 AND parent = $2`, f.volume, inode.id).Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				return ErrNotEmpty
			}
		}
		if all {
			_, err := tx.ExecContext(ctx, `WITH RECURSIVE tree AS (
					SELECT $2::text AS id
					UNION ALL
					SELECT d.child FROM tree t JOIN vfs_dentries d ON d.volume = $1 AND d.parent = t.id
				), removed_dentries AS (
					DELETE FROM vfs_dentries d USING tree t
					WHERE d.volume = $1 AND (d.parent = t.id OR d.child = t.id) RETURNING d.child
				), removed_inodes AS (
					DELETE FROM vfs_inodes i USING tree t WHERE i.volume = $1 AND i.id = t.id RETURNING i.id
				)
				SELECT count(*) FROM removed_inodes`, f.volume, inode.id)
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM vfs_dentries WHERE volume = $1 AND child = $2`, f.volume, inode.id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM vfs_inodes WHERE volume = $1 AND id = $2`, f.volume, inode.id)
		return err
	})
	return pathError("remove", name, err)
}

func (f *pgFS) Rename(oldName, newName string) error {
	if err := f.ready(); err != nil {
		return pathError("rename", oldName, err)
	}
	oldClean, _, err := cleanPath(oldName)
	if err != nil {
		return err
	}
	newClean, _, err := cleanPath(newName)
	if err != nil {
		return err
	}
	if oldClean == "/" || newClean == "/" || pathWithin(oldClean, newClean) {
		return pathError("rename", oldName, ErrInvalid)
	}
	parent, _ := parentOf(newClean)
	if err := f.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	err = f.withTreeTx(context.Background(), func(tx *sql.Tx) error {
		ctx := context.Background()
		source, err := f.resolve(ctx, tx, oldClean)
		if err != nil {
			return err
		}
		if oldClean == newClean {
			return nil
		}
		if _, err := f.resolve(ctx, tx, parent); err != nil {
			return err
		}
		destination, err := f.resolve(ctx, tx, newClean)
		if err == nil {
			if source.kind != destination.kind {
				if destination.kind == "dir" {
					return ErrIsDir
				}
				return ErrNotDir
			}
			if destination.kind == "dir" {
				var count int
				if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM vfs_dentries WHERE volume = $1 AND parent = $2`, f.volume, destination.id).Scan(&count); err != nil {
					return err
				}
				if count != 0 {
					return ErrNotEmpty
				}
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM vfs_dentries WHERE volume = $1 AND child = $2`, f.volume, destination.id); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM vfs_inodes WHERE volume = $1 AND id = $2`, f.volume, destination.id); err != nil {
				return err
			}
		} else if !errors.Is(err, ErrNotExist) {
			return err
		}
		parentInode, err := f.resolve(ctx, tx, parent)
		if err != nil {
			return err
		}
		_, name := parentOf(newClean)
		result, err := tx.ExecContext(ctx, `UPDATE vfs_dentries SET parent = $3, name = $4
			WHERE volume = $1 AND child = $2`, f.volume, source.id, parentInode.id, name)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			return ErrNotExist
		}
		_, err = tx.ExecContext(ctx, `UPDATE vfs_inodes SET mod_time = now() WHERE volume = $1 AND id = $2`, f.volume, source.id)
		return err
	})
	return pathError("rename", oldName, err)
}
