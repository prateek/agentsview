package db

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync/atomic"

	"go.kenn.io/kit/atomicfile"
)

// CapturePolicy remembers whether a writer has observed a local session
// archive. A fresh profile may only have an outbox. A previously observed
// archive disappearing during a swap is never permission to upload.
type CapturePolicy struct {
	// ArchiveMarker keeps the archive requirement across writer restarts.
	// Leave it empty for checks that must never write to the outbox.
	ArchiveMarker string
	seen          atomic.Bool
}

// Blocked checks the current deletion policy without opening an archive
// for writing or creating an empty one. With no IDs, report whether any local
// decisions require identifying the members of a raw source. Reopen by path
// on each check so a watch sees exclusions after an atomic archive rebuild.
func (p *CapturePolicy) Blocked(ctx context.Context, path string, ids []string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if pending, err := CompactRecoveryPending(path); err != nil || pending {
		return true, errors.New("cannot check capture policy during archive recovery")
	}
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) && !p.seen.Load() {
		for _, evidence := range []string{path + ".failed", path + "-wal", path + "-shm", p.ArchiveMarker} {
			if evidence == "" {
				continue
			}
			if _, err := os.Lstat(evidence); !errors.Is(err, os.ErrNotExist) {
				return true, errors.New("cannot check capture policy of a missing archive")
			}
		}
		return false, nil
	} else if err != nil {
		return false, err
	}
	if p.ArchiveMarker != "" && !p.seen.Load() {
		if err := atomicfile.WriteNew(p.ArchiveMarker, nil, atomicfile.WithPrivate()); err != nil && !errors.Is(err, os.ErrExist) {
			return true, err
		}
	}
	p.seen.Store(true)
	conn, err := sql.Open(sqliteArchiveDriverName, makeDSN(path, true))
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var blocked bool
	if len(ids) == 0 {
		err = conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM excluded_sessions)
            OR EXISTS(SELECT 1 FROM sessions WHERE deleted_at IS NOT NULL)`).Scan(&blocked)
		return blocked, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	for _, id := range ids {
		if err = tx.QueryRowContext(ctx, sessionHiddenQuery, id).Scan(&blocked); err != nil || blocked {
			return blocked, err
		}
	}
	return false, tx.Commit()
}
