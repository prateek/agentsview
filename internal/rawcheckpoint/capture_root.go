package rawcheckpoint

import (
	"context"

	"go.kenn.io/agentsview/internal/parser"
)

// CaptureRootPath recovers the local root of a queued generation, even when
// that root is no longer part of current discovery.
func (s *Store) CaptureRootPath(ctx context.Context, provider parser.AgentType, id string) (string, error) {
	var root string
	err := s.db.QueryRowContext(ctx, `SELECT local_root FROM configured_roots WHERE provider = ? AND id = ?`, string(provider), id).Scan(&root)
	return root, err
}
