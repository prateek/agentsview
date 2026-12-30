package db

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

var s3RevisionID = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ParseS3SessionPath reads the revision stored with a particular session.
// Its source may already have advanced past a retained branch's revision.
func ParseS3SessionPath(machine, path string) (source, id string, ok bool) {
	source, id, found := splitS3SessionPath(machine, path)
	if !found || !s3RevisionID.MatchString(source) || !s3RevisionID.MatchString(id) {
		return "", "", false
	}
	return source, id, true
}

func splitS3SessionPath(machine, path string) (source, id string, ok bool) {
	ref, ok := strings.CutPrefix(path, s3SessionScheme+machine+"/")
	if !ok {
		return "", "", false
	}
	return strings.Cut(ref, "/")
}

// contentSnapshot binds lexical matches to their originals before a concurrent
// refresh can replace the sessions. Only page rows need the extra lookup.
func (db *DB) contentSnapshot(ctx context.Context, search func(*sql.Tx) ([]ContentMatch, error)) ([]ContentMatch, error) {
	snapshot, err := db.BeginMessageSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	matches, err := search(snapshot.tx)
	if err != nil {
		return nil, err
	}
	return matches, pinS3Matches(ctx, snapshot.tx, matches)
}

func pinS3Matches(ctx context.Context, tx *sql.Tx, matches []ContentMatch) error {
	var ids []string
	for i := range matches {
		if strings.Contains(matches[i].SessionID, "~") {
			ids = append(ids, matches[i].SessionID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	pins := make(map[string]string)
	err := queryChunked(ids, func(chunk []string) error {
		placeholders, args := InPlaceholders(chunk)
		rows, err := tx.QueryContext(ctx, `SELECT id, machine, COALESCE(file_path,'') FROM sessions WHERE id IN `+placeholders, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var session, machine, path string
			if err := rows.Scan(&session, &machine, &path); err != nil {
				return err
			}
			_, pins[session], _ = ParseS3SessionPath(machine, path)
		}
		return rows.Err()
	})
	if err != nil {
		return fmt.Errorf("reading search revision pins: %w", err)
	}
	for i := range matches {
		matches[i].S3ManifestID = pins[matches[i].SessionID]
	}
	return nil
}
