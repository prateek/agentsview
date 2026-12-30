package nativeevict

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
)

func TestLineageCacheRechecksChangesAndSiblings(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	temp, _, _ := nativeDetachFixture(t)
	const id = "11111111-1111-4111-8111-111111111111"
	const parent = "22222222-2222-4222-8222-222222222222"
	transcript := filepath.Join(filepath.Dir(temp), "rollout-2026-01-01T01-01-01-"+id+".jsonl")
	standalone := []byte(`{"type":"session_meta","payload":{"id":"` + id + `"}}` + "\n")
	dependent := []byte(`{"type":"session_meta","payload":{"id":"` + parent + `"}}` + "\n")
	require.NoError(t, os.WriteFile(transcript, standalone, 0o600))
	cache := make(lineageCache)
	check := func(wantStandalone bool) {
		t.Helper()
		info, err := cache.inspect(ctx, parser.AgentCodex, transcript)
		require.NoError(t, err)
		require.Equal(t, wantStandalone, info.Standalone)
		require.Equal(t, !wantStandalone, info.RelatedIDs[parent])
	}
	check(true)
	first := cache[transcript]
	require.NotNil(t, first)
	check(true)
	require.Same(t, first, cache[transcript])
	// An in-place dependency edit may preserve both size and mtime.
	info, err := os.Stat(transcript)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(transcript, dependent, 0o600))
	require.NoError(t, os.Chtimes(transcript, info.ModTime(), info.ModTime()))
	check(false)
	require.NoError(t, os.WriteFile(transcript, standalone, 0o600))
	check(true)

	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, encoder.Close()) })
	sibling := transcript + ".zst"
	require.NoError(t, os.WriteFile(sibling, encoder.EncodeAll(dependent, nil), 0o600))
	check(false)
	require.NoError(t, os.Remove(sibling))
	check(true)

	// An uncertain identity falls back to fresh inspection.
	require.NoError(t, os.Link(transcript, transcript+".link"))
	check(true)
	require.Empty(t, cache)
}
