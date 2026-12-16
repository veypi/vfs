package vfs

import (
	"context"
	"time"
)

// CollectGarbage deletes unreferenced old blobs. Live read pins protect open
// remote handles; a crashed reader's pin expires automatically.
func (f *pgFS) CollectGarbage(ctx context.Context, olderThan time.Duration) (int, error) {
	if err := f.ready(); err != nil {
		return 0, err
	}
	if olderThan < 0 {
		return 0, ErrInvalid
	}
	if _, err := f.db.ExecContext(ctx, `DELETE FROM vfs_pins WHERE volume = $1 AND expires_at <= now()`, f.volume); err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-olderThan)
	rows, err := f.db.QueryContext(ctx, `SELECT b.id, COALESCE(b.object_key, '')
		FROM vfs_blobs b
		WHERE b.volume = $1 AND b.created_at < $2
			AND NOT EXISTS (SELECT 1 FROM vfs_inodes i WHERE i.volume = b.volume AND i.blob_id = b.id)
			AND NOT EXISTS (SELECT 1 FROM vfs_pins p WHERE p.volume = b.volume AND p.blob_id = b.id AND p.expires_at > now())
		ORDER BY b.created_at LIMIT 100`, f.volume, cutoff)
	if err != nil {
		return 0, err
	}
	type candidate struct{ id, key string }
	var candidates []candidate
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.id, &item.key); err != nil {
			rows.Close()
			return 0, err
		}
		candidates = append(candidates, item)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	removed := 0
	for _, item := range candidates {
		if item.key != "" {
			if err := f.objects.Delete(ctx, item.key); err != nil {
				return removed, err
			}
		}
		result, err := f.db.ExecContext(ctx, `DELETE FROM vfs_blobs WHERE volume = $1 AND id = $2
			AND NOT EXISTS (SELECT 1 FROM vfs_inodes i WHERE i.volume = $1 AND i.blob_id = $2)`, f.volume, item.id)
		if err != nil {
			return removed, err
		}
		if n, _ := result.RowsAffected(); n > 0 {
			removed++
		}
	}
	return removed, nil
}
