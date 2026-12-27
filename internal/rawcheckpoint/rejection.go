package rawcheckpoint

import (
	"context"
	"database/sql"
	"errors"
)

// CaptureRejection is safe for local status. Never persist the raw error,
// which may contain a path or transcript content.
type CaptureRejection string

const (
	RejectSourceSize   CaptureRejection = "source_too_large"
	RejectManifestSize CaptureRejection = "manifest_too_large"
	RejectSQLite       CaptureRejection = "sqlite_damaged"
	RejectPolicy       CaptureRejection = "privacy_policy"
)

func (r CaptureRejection) valid() bool {
	switch r {
	case RejectSourceSize, RejectManifestSize, RejectSQLite, RejectPolicy:
		return true
	}
	return false
}

// RecordCaptureRejection uses the same outstanding coverage gaps as the
// outbox. Committing that source or verifying its unchanged contents clears
// the gap atomically. Capturing another source in the root leaves it intact.
func (s *Store) RecordCaptureRejection(ctx context.Context, source SourceIdentity, reason CaptureRejection) error {
	if !reason.valid() || source.Provider == "" || source.SourceKey == "" || source.ConfiguredRootID == "" {
		return errors.New("rawcheckpoint: invalid capture rejection")
	}
	return s.withImmediateWrite(ctx, "record capture rejection", func(conn *sql.Conn) error {
		return setSourceCoverageDegradedConn(ctx, conn, source, string(reason), s.now().UTC())
	})
}
