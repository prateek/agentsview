package rawcheckpoint

import (
	"context"
	"database/sql"
	"errors"
)

// CompletedBackfillManifests returns the immutable receipts for one sealed run.
// Reading current heads here could mix later uploads into an older inventory.
func (s *Store) CompletedBackfillManifests(ctx context.Context, runID string) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	var total int64
	err = tx.QueryRowContext(ctx, `SELECT watermark FROM backfill_runs
        WHERE run_id=? AND discovery='sealed' AND complete=1 AND error_class=''
        AND invalidated=0 AND watermark=captured AND captured=acknowledged`, runID).Scan(&total)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrBackfillIncomplete
	}
	if err != nil {
		return nil, err
	}
	if total == 0 || total > 100000 {
		return nil, errors.New("snapshot requires between 1 and 100000 sources")
	}
	rows, err := tx.QueryContext(ctx, `SELECT manifest_id FROM backfill_members
        WHERE run_id=? AND status='acknowledged' AND manifest_id<>'' AND receipt<>'' AND generation>0
        ORDER BY ordinal`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var manifests []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		manifests = append(manifests, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if int64(len(manifests)) != total {
		return nil, ErrBackfillIncomplete
	}
	return manifests, nil
}
