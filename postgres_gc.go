package vfs

import (
	"context"
	"database/sql"
	"time"
)

// CollectGarbage deletes unreferenced old blobs. Live read pins protect open
// remote handles; crashed readers and writers are reclaimed after their leases
// expire. Object deletion happens only after a transaction claims the blob.
func (f *pgFS) CollectGarbage(ctx context.Context, olderThan time.Duration) (int, error) {
	if err := f.ready(); err != nil {
		return 0, err
	}
	if olderThan < 0 {
		return 0, ErrInvalid
	}
	if ctx == nil {
		return 0, ErrInvalid
	}
	if _, err := f.db.ExecContext(ctx, `DELETE FROM vfs_pins WHERE volume = $1 AND expires_at <= now()`, f.volume); err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-olderThan)
	rows, err := f.db.QueryContext(ctx, `SELECT b.id, b.state, COALESCE(b.object_key, '')
		FROM vfs_blobs b
		WHERE b.volume = $1 AND b.created_at < $2
			AND NOT EXISTS (SELECT 1 FROM vfs_inodes i WHERE i.volume = b.volume AND i.blob_id = b.id)
			AND NOT EXISTS (SELECT 1 FROM vfs_pins p WHERE p.volume = b.volume AND p.blob_id = b.id AND p.expires_at > now())
			AND (
				b.state IN ('ready', 'deleting') OR
				(b.state = 'uploading' AND NOT EXISTS (
					SELECT 1 FROM vfs_leases l
					WHERE l.volume = b.volume AND l.token = b.owner_token AND l.expires_at > now()
				))
			)
		ORDER BY b.created_at LIMIT 100`, f.volume, cutoff)
	if err != nil {
		return 0, err
	}
	type candidate struct{ id, state, key string }
	var candidates []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.state, &item.key); err != nil {
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, item)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	token, err := newID("gc")
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, item := range candidates {
		claimed := false
		err := f.withTx(ctx, false, func(tx *sql.Tx) error {
			result, err := tx.ExecContext(ctx, `UPDATE vfs_blobs b SET state = 'deleting', owner_token = $3
				WHERE b.volume = $1 AND b.id = $2 AND b.state = $4 AND b.created_at < $5
					AND NOT EXISTS (SELECT 1 FROM vfs_inodes i WHERE i.volume = b.volume AND i.blob_id = b.id)
					AND NOT EXISTS (SELECT 1 FROM vfs_pins p WHERE p.volume = b.volume AND p.blob_id = b.id AND p.expires_at > now())
					AND (
						b.state <> 'uploading' OR NOT EXISTS (
							SELECT 1 FROM vfs_leases l
							WHERE l.volume = b.volume AND l.token = b.owner_token AND l.expires_at > now()
						)
					)`, f.volume, item.id, token, item.state, cutoff)
			if err != nil {
				return err
			}
			n, _ := result.RowsAffected()
			claimed = n == 1
			return nil
		})
		if err != nil {
			return removed, err
		}
		if !claimed {
			continue
		}
		if item.key != "" {
			if err := f.objects.Delete(ctx, item.key); err != nil {
				f.restoreGCClaim(item, token)
				return removed, err
			}
		}
		result, err := f.db.ExecContext(ctx, `DELETE FROM vfs_blobs WHERE volume = $1 AND id = $2
			AND state = 'deleting' AND owner_token = $3`, f.volume, item.id, token)
		if err != nil {
			f.restoreGCClaim(item, token)
			return removed, err
		}
		if n, _ := result.RowsAffected(); n == 1 {
			removed++
		}
	}
	return removed, nil
}

func (f *pgFS) restoreGCClaim(item struct{ id, state, key string }, token string) {
	_, _ = f.db.Exec(`UPDATE vfs_blobs SET state = $3, owner_token = ''
		WHERE volume = $1 AND id = $2 AND state = 'deleting' AND owner_token = $4`,
		f.volume, item.id, item.state, token)
}
