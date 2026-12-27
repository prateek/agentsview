package rawcheckpoint

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"go.kenn.io/agentsview/internal/httputil"
)

var (
	ErrDestinationMismatch = errors.New("rawcheckpoint: server does not match the checkpoint; use a separate AGENTSVIEW_DATA_DIR for another server")
	ErrDestinationUnknown  = errors.New("rawcheckpoint: existing uploads have no recorded server; use a separate AGENTSVIEW_DATA_DIR and a newly enrolled device")
)

// EnsureDestination binds both watch and backfill uploads to one server. A
// checkpoint with earlier uploads but no server URL cannot prove their destination.
func (s *Store) EnsureDestination(ctx context.Context, destination string) error {
	destination, err := normalizeDestination(destination)
	if err != nil {
		return err
	}
	return s.withImmediateWrite(ctx, "ensure destination", func(conn *sql.Conn) error {
		return ensureDestinationConn(ctx, conn, destination)
	})
}

func normalizeDestination(destination string) (string, error) {
	u, err := httputil.ParseDestination(strings.TrimRight(strings.TrimSpace(destination), "/"))
	if err != nil {
		return "", errors.New("rawcheckpoint: server URL is invalid")
	}
	return u.String(), nil
}

// Earlier checkpoints and resumable runs retained explicit default ports.
func sameDestination(stored, canonical string) bool {
	normalized, err := normalizeDestination(stored)
	return err == nil && normalized == canonical
}

func ensureDestinationConn(ctx context.Context, conn *sql.Conn, destination string) error {
	var stored string
	if err := conn.QueryRowContext(ctx, `SELECT destination FROM outbox_config WHERE id=1`).Scan(&stored); err != nil {
		return err
	}
	if sameDestination(stored, destination) {
		return nil
	}
	if stored != "" {
		return ErrDestinationMismatch
	}
	var uploaded bool
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM raw_sources WHERE head_receipt != '')
		OR EXISTS (SELECT 1 FROM outbox_generations WHERE state = 'finalized')`).Scan(&uploaded); err != nil {
		return err
	}
	if uploaded {
		return ErrDestinationUnknown
	}
	_, err := conn.ExecContext(ctx, `UPDATE outbox_config SET destination=? WHERE id=1`, destination)
	return err
}

// CheckDestination verifies the existing binding without claiming a new one.
// A local retention request must never enroll the writer against another store.
func (s *Store) CheckDestination(ctx context.Context, destination string) error {
	destination, err := normalizeDestination(destination)
	if err != nil {
		return err
	}
	var stored string
	if err := s.db.QueryRowContext(ctx, `SELECT destination FROM outbox_config WHERE id=1`).Scan(&stored); err != nil {
		return err
	}
	if stored == "" {
		return ErrDestinationUnknown
	}
	if !sameDestination(stored, destination) {
		return ErrDestinationMismatch
	}
	return nil
}
