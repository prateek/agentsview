package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// S3Head identifies one source generation.
type S3Head struct {
	ID         string `json:"manifest_id"`
	Generation int64  `json:"generation"`
}

// S3Position binds a manifest in the verified history to one source slot.
type S3Position struct {
	Source     string
	Generation int64
}

// S3State separates a verified catalog observation from the last successful
// parse. Target identifies the parser and content policy used for Indexed.
type S3State struct {
	Observed S3Head `json:"observed"`
	Indexed  string `json:"indexed"`
	Target   string `json:"target"`
}

// HasS3Readers also covers disabled subscriptions whose imported rows persist.
// A read-only replica push can open a pre-feature archive without migrating it.
func (d *DB) HasS3Readers(ctx context.Context) (bool, error) {
	tx, err := d.BeginReadTx(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	if exists, err := txHasTable(ctx, tx, "s3_readers"); err != nil || !exists {
		return false, err
	}
	var has bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM s3_readers)`).Scan(&has)
	return has, err
}

// S3Progress lists the visible sessions belonging to a source's indexed revision.
type S3Progress struct {
	S3State
	Sessions []string `json:"sessions"`
}

// S3ReaderProgress reads revisions and their session IDs from one snapshot.
func (d *DB) S3ReaderProgress(ctx context.Context, machine string) (map[string]S3Progress, error) {
	tx, err := d.BeginReadTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	progress := make(map[string]S3Progress)
	if exists, err := txHasTable(ctx, tx, "s3_readers"); err != nil || !exists {
		return progress, err
	}
	states, err := s3ReaderStates(ctx, tx, machine)
	if err != nil {
		return nil, err
	}
	for source, state := range states {
		progress[source] = S3Progress{S3State: state, Sessions: []string{}}
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.source,r.session_id
        FROM s3_reader_sessions r JOIN sessions s ON s.id=r.session_id AND s.machine=r.machine
        WHERE r.machine=? AND s.deleted_at IS NULL AND s.source_missing_at IS NULL
        ORDER BY r.source,r.session_id`, machine)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var source, id string
		if err := rows.Scan(&source, &id); err != nil {
			return nil, err
		}
		entry := progress[source]
		entry.Sessions = append(entry.Sessions, id)
		progress[source] = entry
	}
	return progress, rows.Err()
}

func s3ReaderStates(ctx context.Context, q messageRowsQuerier, machine string) (map[string]S3State, error) {
	rows, err := q.QueryContext(ctx, `SELECT source,observed_id,generation,indexed_id,target
        FROM s3_reader_sources WHERE machine=?`, machine)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]S3State)
	for rows.Next() {
		var source string
		var state S3State
		if err := rows.Scan(&source, &state.Observed.ID, &state.Observed.Generation, &state.Indexed, &state.Target); err != nil {
			return nil, err
		}
		states[source] = state
	}
	return states, rows.Err()
}

func s3ReaderBindingTx(ctx context.Context, tx *sql.Tx, machine, binding string) error {
	if err := archiveReceiverTx(ctx, tx); err != nil {
		return err
	}
	if err := rejectLocalMachineTx(ctx, tx, machine); err != nil {
		return err
	}
	var matches bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM s3_readers WHERE machine=? AND binding=?)`, machine, binding).Scan(&matches); err != nil {
		return err
	}
	if !matches {
		return fmt.Errorf("%w: S3 reader name or destination changed", ErrArchiveSourceConflict)
	}
	return nil
}

// ObserveS3Catalog records a complete, already verified catalog before
// parsing. Even an unparseable revision must remain in later histories.
func (d *DB) ObserveS3Catalog(ctx context.Context, machine, binding string, heads map[string]S3Head, history map[string]S3Position) (map[string]S3State, error) {
	if err := d.requireWritable(); err != nil {
		return nil, err
	}
	if err := rawArchiveFields(machine, binding); err != nil {
		return nil, err
	}
	if strings.ContainsAny(machine, "~/") {
		return nil, ErrArchiveSourceConflict
	}
	var states map[string]S3State
	err := d.Update(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO s3_readers(machine,binding) VALUES(?,?) ON CONFLICT DO NOTHING`, machine, binding); err != nil {
			return err
		}
		if err := s3ReaderBindingTx(ctx, tx, machine, binding); err != nil {
			return err
		}
		var err error
		states, err = s3ReaderStates(ctx, tx, machine)
		if err != nil {
			return err
		}
		for source, state := range states {
			prior := state.Observed
			next := heads[source]
			if next.Generation < prior.Generation || (next.Generation == prior.Generation && next.ID != prior.ID) ||
				history[prior.ID] != (S3Position{Source: source, Generation: prior.Generation}) {
				return fmt.Errorf("%w: S3 catalog lost a previously observed revision", ErrArchiveSourceConflict)
			}
		}
		for source, next := range heads {
			if next.Generation <= 0 || rawArchiveFields(source, next.ID) != nil || strings.Contains(source, "/") || strings.Contains(next.ID, "/") ||
				history[next.ID] != (S3Position{Source: source, Generation: next.Generation}) {
				return fmt.Errorf("%w: invalid S3 catalog head", ErrArchiveSourceConflict)
			}
			state := states[source]
			if next == state.Observed {
				continue
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO s3_reader_sources(machine,source,observed_id,generation)
                VALUES(?,?,?,?) ON CONFLICT(machine,source) DO UPDATE SET
                observed_id=excluded.observed_id,generation=excluded.generation`, machine, source, next.ID, next.Generation)
			if err != nil {
				return err
			}
			state.Observed = next
			states[source] = state
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return states, nil
}

// S3SessionPath identifies the installed source revision without storing a credential or a local path.
func S3SessionPath(machine, source, id string) string {
	return "s3-archive://" + machine + "/" + source + "/" + id
}

// CheckS3Session checks the current row, not the newest catalog revision.
// A pending or rejected generation leaves the prior indexed files available.
func (d *DB) CheckS3Session(ctx context.Context, machine, binding, source, sessionID, manifestID string) error {
	var found bool
	err := d.getReader().QueryRowContext(ctx, `SELECT EXISTS(
        SELECT 1 FROM s3_reader_sessions r JOIN s3_readers a USING(machine) JOIN sessions s ON s.id=r.session_id
        WHERE r.machine=? AND a.binding=? AND r.source=? AND s.id=? AND s.machine=r.machine
        AND s.file_path=? AND s.deleted_at IS NULL)`, machine, binding, source, sessionID, S3SessionPath(machine, source, manifestID)).Scan(&found)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: selected S3 session has changed", ErrArchiveSourceConflict)
	}
	return nil
}

// PublishS3Source commits all parsed sessions and the source's index position
// together. A concurrent observation or reparse invalidates this work.
func (d *DB) PublishS3Source(ctx context.Context, machine, binding, source string, expected S3State, target string, writes []SessionBatchWrite) error {
	if len(writes) == 0 {
		return errors.New("cannot publish an empty S3 source")
	}
	if err := rawArchiveFields(machine, binding, source, expected.Observed.ID, target); err != nil {
		return err
	}
	writes = slices.Clone(writes)
	seen := make(map[string]bool, len(writes))
	path := S3SessionPath(machine, source, expected.Observed.ID)
	for i, w := range writes {
		s := w.Session
		suffix, ok := strings.CutPrefix(s.ID, machine+"~")
		if !ok || suffix == "" || strings.Contains(suffix, "~") || s.Machine != machine || seen[s.ID] ||
			s.FilePath == nil || *s.FilePath != path || w.ArchiveProvenance != nil {
			return fmt.Errorf("%w: invalid or duplicate S3 session identity", ErrArchiveSourceConflict)
		}
		seen[s.ID] = true
		writes[i].s3Source = source
		writes[i].ReplaceMessages = true
		writes[i].KeepTrashedCopyOnlyOnPinLoss = true
	}
	_, err := d.writeSessionBatchAtomic(ctx, writes, func(ctx context.Context, tx *sql.Tx) error {
		if err := s3ReaderBindingTx(ctx, tx, machine, binding); err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, `UPDATE s3_reader_sources SET indexed_id=observed_id,target=?
            WHERE machine=? AND source=? AND observed_id=? AND generation=? AND indexed_id=? AND target=?`,
			target, machine, source, expected.Observed.ID, expected.Observed.Generation, expected.Indexed, expected.Target)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return fmt.Errorf("%w: S3 source changed during indexing", ErrArchiveSourceConflict)
		}
		if err := checkS3MembershipTx(ctx, tx, machine, source, seen); err != nil {
			return err
		}
		for _, w := range writes {
			if err := reserveS3SessionTx(ctx, tx, w); err != nil {
				return err
			}
		}
		return nil
	})
	return err
}

// Never mix searchable rows from different revisions of a single source.
// An ID remains restorable from Trash until permanent deletion removes its row.
func checkS3MembershipTx(ctx context.Context, tx *sql.Tx, machine, source string, seen map[string]bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT r.session_id
        FROM s3_reader_sessions r JOIN sessions s ON s.id=r.session_id
        WHERE r.machine=? AND r.source=?`, machine, source)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if !seen[id] {
			return fmt.Errorf("%w: S3 revision omits a previously indexed session", ErrArchiveSourceConflict)
		}
	}
	return rows.Err()
}

// Claim only unoccupied IDs. A preexisting session without the same durable
// reservation belongs to a different route, regardless of its file path.
func reserveS3SessionTx(ctx context.Context, tx *sql.Tx, w SessionBatchWrite) error {
	s := w.Session
	_, err := tx.ExecContext(ctx, `INSERT INTO s3_reader_sessions(session_id,machine,source)
        SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM sessions WHERE id=?)
        ON CONFLICT(session_id) DO NOTHING`, s.ID, s.Machine, w.s3Source, s.ID)
	if err != nil {
		return err
	}
	var owns bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM s3_reader_sessions
        WHERE session_id=? AND machine=? AND source=?)`, s.ID, s.Machine, w.s3Source).Scan(&owns); err != nil {
		return err
	}
	if !owns {
		return fmt.Errorf("%w: S3 session already belongs to another source", ErrArchiveSourceConflict)
	}
	return nil
}
