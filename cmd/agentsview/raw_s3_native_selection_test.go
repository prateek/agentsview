package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/nativeevict"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawselection"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestSelectNativeFiles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	home := t.TempDir()
	claude := filepath.Join(home, "projects")
	codex := filepath.Join(home, "sessions")
	const thread = "11111111-1111-4111-8111-111111111111"
	chat := filepath.Join(claude, "demo", thread+".jsonl")
	rollout := filepath.Join(codex, "2026", "01", "02", "rollout-2026-01-02T03-04-05-"+thread+".jsonl")
	const claudeRecord = `{"type":"user","sessionId":"` + thread + `","uuid":"22222222-2222-4222-8222-222222222222","parentUuid":null,"message":{"role":"user","content":"hello"}}`
	const codexRecord = `{"type":"session_meta","payload":{"id":"` + thread + `"}}`
	for name, record := range map[string]string{chat: claudeRecord, rollout: codexRecord} {
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
		require.NoError(t, os.WriteFile(name, []byte(record+"\n"), 0o600))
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
	selected, err := rawselection.Backfill(t.Context(), cfg, names)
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
	selector, err := nativeevict.NewSelector(ctx, checkpoint, device, revisions)
	require.NoError(t, err)
	selectBoth := func() []nativeCandidate {
		candidates, err := selectNativeFiles(ctx, cfg, names, selector, "")
		require.NoError(t, err)
		require.Len(t, candidates, 2)
		return candidates
	}
	for i, candidate := range selectBoth() {
		require.Empty(t, candidate.Reason)
		require.Equal(t, revisions[i].ID, candidate.Revision.ID)
	}
	_, err = nativeevict.NewSelector(ctx, checkpoint, "another-device", revisions)
	require.Error(t, err)

	cfg.InstallationID = "writer"
	cfg.ReportingMachineID = "local-machine"
	cfg.SourceMachines = map[parser.AgentType]map[string]string{
		parser.AgentClaude: {home: "local-machine", claude: "writer"},
		parser.AgentCodex:  {home: "writer", codex: "local-machine"},
	}
	peer := selectBoth()
	require.Contains(t, peer[0].Reason, "another machine")
	require.Empty(t, peer[1].Reason)
	cfg.SourceMachines = nil

	const child = "33333333-3333-4333-8333-333333333333"
	for path, contents := range map[string]string{
		filepath.Join(filepath.Dir(chat), child+".jsonl"):                                   `{"type":"user","forkedFrom":{"sessionId":"` + thread + `"}}`,
		filepath.Join(filepath.Dir(rollout), "rollout-2026-01-02T03-04-06-"+child+".jsonl"): `{"type":"session_meta","payload":{"id":"` + child + `","thread_source":"subagent","parent_thread_id":"` + thread + `"}}`,
	} {
		require.NoError(t, os.WriteFile(path, []byte(contents+"\n"), 0o600))
	}
	// A dependency created between initial selection and targeted
	// recheck must pin its parent even if the child has no receipt.
	for _, parent := range []string{chat, rollout} {
		resolved, err := filepath.EvalSymlinks(parent)
		require.NoError(t, err)
		rechecked, err := selectNativeFiles(ctx, cfg, names, selector, resolved)
		require.NoError(t, err)
		require.Len(t, rechecked, 1)
		require.Equal(t, "shared dependency", rechecked[0].Reason)
	}
	pinned, err := selectNativeFiles(ctx, cfg, names, selector, "")
	require.NoError(t, err)
	require.Len(t, pinned, 4)
	for _, c := range pinned {
		if c.Revision.ID != "" {
			require.Equal(t, "shared dependency", c.Reason)
		} else {
			require.NoError(t, os.Remove(c.Path))
		}
	}

	// Raw discovery normally skips the compressed sibling. A parent
	// referenced only by that copy still has to remain on disk.
	childPath := filepath.Join(filepath.Dir(rollout), "rollout-2026-01-02T03-04-06-"+child+".jsonl")
	require.NoError(t, os.WriteFile(childPath, []byte(strings.Replace(codexRecord, thread, child, 1)+"\n"), 0o600))
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, encoder.Close()) })
	metadata := []byte(`{"type":"session_meta","payload":{"id":"` + child + `","thread_source":"subagent","parent_thread_id":"` + thread + `"}}` + "\n")
	require.NoError(t, os.WriteFile(childPath+".zst", encoder.EncodeAll(metadata, nil), 0o600))
	withSibling, err := selectNativeFiles(ctx, cfg, names, selector, "")
	require.NoError(t, err)
	require.Len(t, withSibling, 3)
	require.Equal(t, "shared dependency", withSibling[1].Reason)
	require.NotEmpty(t, withSibling[2].Reason)
	require.NoError(t, os.Remove(childPath+".zst"))
	require.NoError(t, os.Remove(childPath))
	revisions[0].Generation++
	selector, err = nativeevict.NewSelector(ctx, checkpoint, device, revisions)
	require.NoError(t, err)
	got := selectBoth()
	require.NotEmpty(t, got[0].Reason)
	require.Empty(t, got[1].Reason)
	revisions[0].Generation--
	selector, err = nativeevict.NewSelector(ctx, checkpoint, device, revisions)
	require.NoError(t, err)

	require.NoError(t, os.Mkdir(strings.TrimSuffix(chat, ".jsonl"), 0o700))
	got = selectBoth()
	require.NotEmpty(t, got[0].Reason)
	require.Empty(t, got[1].Reason)
	require.NoError(t, os.WriteFile(rollout+".zst", nil, 0o600))
	got = selectBoth()
	require.NotEmpty(t, got[1].Reason)

	cfg.AgentDirs[parser.AgentCodex] = []string{filepath.Join(home, "missing")}
	candidates, err := selectNativeFiles(ctx, cfg, names, selector, "")
	require.Error(t, err)
	require.Empty(t, candidates)
}
