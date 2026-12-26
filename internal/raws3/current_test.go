package raws3

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/objectstore"
)

type countListings struct {
	objectBackend
	rows int
}

func (b *countListings) ListPage(ctx context.Context, prefix, token string, limit int) (objectstore.Page, error) {
	p, err := b.objectBackend.ListPage(ctx, prefix, token, limit)
	b.rows += len(p.Objects)
	return p, err
}

func TestRestoreCurrentValidatesJustOneChain(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, root := historyStore(t)
	const sources = 10
	for i := range sources {
		_, err := s.CommitManifest(ctx, putHistoryFile(t, s, fmt.Sprintf("source-%d", i), "", "first"))
		require.NoError(t, err)
	}
	b := &countListings{objectBackend: s.objects}
	s.objects = b
	revs, err := s.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, sources)
	for _, rev := range revs {
		report, err := s.RestoreCurrent(ctx, filepath.Join(t.TempDir(), "restore"), rev)
		require.NoError(t, err)
		require.True(t, report.Verified)
	}
	require.Equal(t, 2*sources, b.rows)
	old := revs[0]
	next := putHistoryFile(t, s, old.Manifest.SourceKey, old.ID, "next")
	receipt, err := s.CommitManifest(ctx, next)
	require.NoError(t, err)
	dest := filepath.Join(t.TempDir(), "restore")
	_, err = s.RestoreCurrent(ctx, dest, old)
	require.ErrorContains(t, err, "head changed")
	require.NoError(t, os.Remove(filepath.Join(root, s.commitKey(old.Manifest, 1))))
	_, err = s.RestoreCurrent(ctx, dest, Revision{ID: receipt.ManifestID, Manifest: next, Latest: true, Generation: 2})
	require.ErrorContains(t, err, "sequence")
	require.NoDirExists(t, dest)
}
