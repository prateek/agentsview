package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const s3SessionScheme = "s3-archive://"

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
	exists, err := txHasTable(ctx, tx, "s3_readers")
	if err != nil {
		return false, err
	}
	var has bool
	if exists {
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM s3_readers)`).Scan(&has); err != nil || has {
			return has, err
		}
	}
	// An older rebuild could keep imported rows but lose their bindings.
	// Old profiles may also have ingested a resumed home as local files.
	// Detect those paths even if the original directories are now gone.
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE file_path GLOB ?
		OR (file_path NOT LIKE 's3://%' AND (
			lower(replace(file_path, '\', '/')) GLOB '*/s3-materialized/*'
			OR lower(replace(file_path, '\', '/')) GLOB '*/s3-reader-scratch/*'
		)))`, s3SessionScheme+"*").Scan(&has)
	return has, err
}

// S3Progress separates current sessions from retained rows at older revisions.
type S3Progress struct {
	S3State
	Sessions   []string          `json:"sessions"`
	Historical map[string]string `json:"historical,omitempty"`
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
	rows, err := tx.QueryContext(ctx, `SELECT r.source,r.session_id,s.file_path
        FROM s3_reader_sessions r JOIN sessions s ON s.id=r.session_id AND s.machine=r.machine
        WHERE r.machine=? AND s.deleted_at IS NULL AND s.source_missing_at IS NULL
        ORDER BY r.source,r.session_id`, machine)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var source, id, path string
		if err := rows.Scan(&source, &id, &path); err != nil {
			return nil, err
		}
		entry := progress[source]
		storedSource, revision, ok := splitS3SessionPath(machine, path)
		if !ok || storedSource != source || revision == "" || strings.Contains(revision, "/") {
			return nil, fmt.Errorf("%w: invalid S3 reader session path", ErrArchiveSourceConflict)
		}
		if revision == entry.Indexed {
			entry.Sessions = append(entry.Sessions, id)
		} else {
			if entry.Historical == nil {
				entry.Historical = make(map[string]string)
			}
			entry.Historical[id] = revision
		}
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
	// A writable open can defer the version stamp until a full resync.
	version, archiveOnly, err := readUserVersion(ctx, tx)
	if err != nil {
		return err
	}
	if archiveOnly {
		return ErrArchiveOnly
	}
	if version < s3ReaderDataVersion {
		return errors.New("S3 reader requires an archive upgrade. Run source sync before refreshing")
	}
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
		// An empty bucket cannot prove the configured identity. Older readers
		// could reserve a name before the first writer initialized a bucket.
		if _, err := tx.ExecContext(ctx, `DELETE FROM s3_readers WHERE (machine=? OR binding=?)
			AND NOT EXISTS (SELECT 1 FROM s3_reader_sources WHERE machine=s3_readers.machine)`, machine, binding); err != nil {
			return err
		}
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
		if len(heads) == 0 && len(states) == 0 {
			_, err := tx.ExecContext(ctx, `DELETE FROM s3_readers WHERE machine=?`, machine)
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
	return s3SessionScheme + machine + "/" + source + "/" + id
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

// PublishS3Source commits visible members of a complete parse and its position
// together. A concurrent observation or reparse invalidates this work.
func (d *DB) PublishS3Source(ctx context.Context, machine, binding, source string, expected S3State, target string, writes []SessionBatchWrite) error {
	if len(writes) == 0 {
		return errors.New("cannot publish an empty S3 source")
	}
	if err := rawArchiveFields(machine, binding, source, expected.Observed.ID, target); err != nil {
		return err
	}
	seen := make(map[string]bool, len(writes))
	path := S3SessionPath(machine, source, expected.Observed.ID)
	for _, w := range writes {
		s := w.Session
		suffix, ok := strings.CutPrefix(s.ID, machine+"~")
		if !ok || suffix == "" || strings.Contains(suffix, "~") || s.Machine != machine || seen[s.ID] ||
			s.FilePath == nil || *s.FilePath != path || w.ArchiveProvenance != nil {
			return fmt.Errorf("%w: invalid or duplicate S3 session identity", ErrArchiveSourceConflict)
		}
		if s.IsTruncated || s.ParserMalformedLines != 0 || len(w.Messages) == 0 || s.Agent != writes[0].Session.Agent {
			return errors.New("incomplete S3 source")
		}
		seen[s.ID] = true
	}
	_, err := d.writeSessionBatchAtomic(ctx, writes, func(ctx context.Context, tx *sql.Tx) ([]SessionBatchWrite, error) {
		if err := s3ReaderBindingTx(ctx, tx, machine, binding); err != nil {
			return nil, err
		}
		result, err := tx.ExecContext(ctx, `UPDATE s3_reader_sources SET indexed_id=observed_id,target=?
            WHERE machine=? AND source=? AND observed_id=? AND generation=? AND indexed_id=? AND target=?`,
			target, machine, source, expected.Observed.ID, expected.Observed.Generation, expected.Indexed, expected.Target)
		if err != nil {
			return nil, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			return nil, fmt.Errorf("%w: S3 source changed during indexing", ErrArchiveSourceConflict)
		}
		if err := checkS3MembershipTx(ctx, tx, machine, source, path, seen, writes[0].Session); err != nil {
			return nil, err
		}
		visible := make([]SessionBatchWrite, 0, len(writes))
		for _, w := range writes {
			w.s3Source = source
			if err := reserveS3SessionTx(ctx, tx, w); err != nil {
				return nil, err
			}
			var hidden bool
			if err := tx.QueryRowContext(ctx, sessionHiddenQuery, w.Session.ID).Scan(&hidden); err != nil {
				return nil, err
			}
			if hidden {
				// Skipped members must still pass the ownership checks applied
				// to visible members by the batch upsert.
				if err := d.checkArchiveSessionProvenanceTx(ctx, tx, w); err != nil {
					return nil, err
				}
				continue
			}
			w.ReplaceMessages = true
			w.KeepTrashedCopyOnlyOnPinLoss = true
			visible = append(visible, w)
		}
		return visible, nil
	})
	return err
}

// Claude derives branch IDs from the main session ID and a message UUID.
// A complete rewrite can remove these branches. Retain them at their last
// revision, but never infer retirement from another parse of the same bytes.
func checkS3MembershipTx(ctx context.Context, tx *sql.Tx, machine, source, path string, seen map[string]bool, main Session) error {
	rows, err := tx.QueryContext(ctx, `SELECT r.session_id,s.file_path,s.agent,s.relationship_type
        FROM s3_reader_sessions r JOIN sessions s ON s.id=r.session_id
        WHERE r.machine=? AND r.source=?`, machine, source)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, previous, agent, relationship string
		if err := rows.Scan(&id, &previous, &agent, &relationship); err != nil {
			return err
		}
		if seen[id] {
			continue
		}
		if previous == path || agent != "claude" || relationship != "fork" || main.Agent != "claude" ||
			main.RelationshipType == "fork" || !strings.HasPrefix(id, main.ID+"-") {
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
