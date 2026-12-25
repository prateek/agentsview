package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestSelectNativeFiles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	home := t.TempDir()
	claude := filepath.Join(home, "projects")
	codex := filepath.Join(home, "sessions")
	const thread = "11111111-1111-4111-8111-111111111111"
	chat := filepath.Join(claude, "demo", "first.jsonl")
	rollout := filepath.Join(codex, "2026", "01", "02", "rollout-2026-01-02T03-04-05-"+thread+".jsonl")
	for _, name := range []string{chat, rollout} {
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
		require.NoError(t, os.WriteFile(name, []byte("{}\n"), 0o600))
	}

	cfg := config.Config{
		DataDir: home,
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentClaude: {claude},
			parser.AgentCodex:  {codex},
		},
	}
	const device = "example-writer"
	names := []string{"claude", "codex"}
	selected, err := selectRawSyncBackfillProviders(cfg, names)
	require.NoError(t, err)
	checkpoint, err := rawcheckpoint.Open(ctx, rawSyncCheckpointPath(home))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, checkpoint.Close()) })
	require.NoError(t, checkpoint.SetDevice(ctx, device))
	capture := rawcapture.New(checkpoint)
	var revisions []raws3.Revision
	for i, item := range selected {
		d, err := parser.DiscoverRawCaptureSources(ctx, item.Provider)
		require.NoError(t, err)
		require.Len(t, d.Sources, 1)
		_, err = capture.Capture(ctx, item.Provider, d.Sources[0])
		require.NoError(t, err)
		m, ok, err := checkpoint.FinalizeNextManifest(ctx, device)
		require.NoError(t, err)
		require.True(t, ok)
		id := strings.Repeat([]string{"a", "b"}[i], 64)
		commit := rawsync.CommitResult{ManifestID: id, Receipt: id, Generation: 1}
		require.NoError(t, checkpoint.BindFinalizedCommit(ctx, device, m.CaptureID, commit))
		_, err = checkpoint.AcknowledgeGeneration(ctx, device, m.CaptureID, commit)
		require.NoError(t, err)
		revisions = append(revisions, raws3.Revision{ID: id, Generation: 1, Latest: true, Manifest: m})
	}
	selectBoth := func() []nativeCandidate {
		candidates, err := selectNativeFiles(ctx, cfg, names, device, revisions)
		require.NoError(t, err)
		require.Len(t, candidates, 2)
		return candidates
	}
	for i, candidate := range selectBoth() {
		require.Empty(t, candidate.Reason)
		require.Equal(t, revisions[i].ID, candidate.Revision.ID)
	}
	_, err = selectNativeFiles(ctx, cfg, names, "another-device", revisions)
	require.Error(t, err)

	revisions[0].Generation++
	got := selectBoth()
	require.NotEmpty(t, got[0].Reason)
	require.Empty(t, got[1].Reason)
	revisions[0].Generation--

	require.NoError(t, os.Mkdir(strings.TrimSuffix(chat, ".jsonl"), 0o700))
	got = selectBoth()
	require.NotEmpty(t, got[0].Reason)
	require.Empty(t, got[1].Reason)
	require.NoError(t, os.WriteFile(rollout+".zst", nil, 0o600))
	got = selectBoth()
	require.NotEmpty(t, got[1].Reason)

	cfg.AgentDirs[parser.AgentCodex] = []string{filepath.Join(home, "missing")}
	candidates, err := selectNativeFiles(ctx, cfg, names, device, revisions)
	require.Error(t, err)
	require.Empty(t, candidates)
}
