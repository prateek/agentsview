package raws3

import (
	"context"
	"errors"
	"reflect"
	"slices"

	"go.kenn.io/agentsview/internal/rawsync"
)

// CheckRemoval requires a live encrypted head pinned by the writer. Call it
// before RestoreCurrent and again before unlinking. RestoreCurrent checks
// the full chain and the selected revision's payload bytes.
func (s *Store) CheckRemoval(ctx context.Context, rev Revision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.ReadOnly() || s.keys == nil || len(s.keys.signer) != 0 || s.checkpoint == "" {
		return errors.New("native removal requires an encrypted read-only archive and a signed checkpoint")
	}
	if !rev.Latest || rev.Generation < 1 || rev.ID == "" || rev.Manifest.Kind != rawsync.ManifestSnapshot {
		return errors.New("expected a current archive revision")
	}

	// Reject a stale local pin before doing any per-source remote work.
	if err := s.checkRemovalPin(ctx, rev); err != nil {
		return err
	}

	// CheckMode allows empty buckets. A missing marker can never authorize removal.
	meta, err := s.mode.Inspect(ctx, modeKey)
	if err != nil || s.matchMode(ctx, meta, s.modeValue()) != nil {
		return errors.Join(ctx.Err(), errors.New("cannot verify archive mode marker"))
	}

	// Limit work while the local file is detached. List only this source
	// and authenticate the last slot directly, bypassing all catalog caches.
	rows, err := s.listRows(ctx, s.commitPrefix(rev.Manifest))
	if err != nil {
		return errors.Join(ctx.Err(), errors.New("cannot list archive revisions"))
	}
	if int64(len(rows.entries)) != rev.Generation {
		return errors.New("archive head changed")
	}
	for i, row := range rows.entries {
		if row.Key != s.commitKey(rev.Manifest, int64(i+1)) {
			return errors.New("archive source sequence changed")
		}
	}
	last := listedCommit{row: rows.entries[len(rows.entries)-1]}
	head, err := s.readCommit(ctx, &last, nil, false)
	// Native recovery uses the caller's paths. They must come from this signed manifest.
	if err != nil || head.ID != rev.ID || !reflect.DeepEqual(head.Manifest, rev.Manifest) {
		return errors.Join(ctx.Err(), errors.New("cannot verify current archive head"))
	}

	// Catch writer progress during the remote reads.
	return s.checkRemovalPin(ctx, rev)
}

// An ancestor pin is sufficient for browsing but never for removal.
func (s *Store) checkRemovalPin(ctx context.Context, rev Revision) error {
	heads, err := s.readCheckpoint(ctx)
	if err != nil {
		return errors.Join(ctx.Err(), errors.New("cannot verify signed checkpoint"))
	}
	if !slices.Contains(heads, checkpointHead{rev.ID, rev.Generation}) {
		return errors.New("signed checkpoint does not pin this current revision")
	}
	return ctx.Err()
}
