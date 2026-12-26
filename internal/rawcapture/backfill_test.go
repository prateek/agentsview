package rawcapture

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestBackfillCaptureReusesDurableBindingAfterAppend(t *testing.T) {
	store, _ := openCapturerTestStore(t, 1<<20)
	require.NoError(t, store.SetDevice(t.Context(), "device-a"))
	provider, source, path := captureFileProvider(t, "first\n")
	root, err := store.ResolveConfiguredRoot(t.Context(), parser.AgentClaude, provider.plan.ConfiguredRoot)
	require.NoError(t, err)
	_, err = store.BeginBackfill(t.Context(), rawcheckpoint.BackfillRunSpec{RunID: "run-a", DeviceID: "device-a", Destination: "https://ingest.example", Providers: []parser.AgentType{parser.AgentClaude}, Roots: []rawcheckpoint.BackfillSelection{{Provider: parser.AgentClaude, ConfiguredRootID: root.ID}}})
	require.NoError(t, err)
	first, err := New(store).CaptureForBackfill(t.Context(), provider, source, "run-a")
	require.NoError(t, err)
	member, found, err := store.BackfillSource(t.Context(), "run-a", first.Source)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, first.CaptureID, member.CaptureID)
	require.NoError(t, os.WriteFile(path, []byte("first\nsecond\n"), 0o600))
	retry, err := New(store).CaptureForBackfill(t.Context(), provider, source, "run-a")
	require.NoError(t, err)
	require.Equal(t, first.CaptureID, retry.CaptureID)
	gen, found, err := store.NextGeneration(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(6), gen.Entries[0].Length)
}

func TestBackfillUnchangedBindsPendingAndAcknowledgedBase(t *testing.T) {
	for _, ack := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "acknowledged"}[ack], func(t *testing.T) {
			store, _ := openCapturerTestStore(t, 1<<20)
			require.NoError(t, store.SetDevice(t.Context(), "device-a"))
			require.NoError(t, store.EnsureDestination(t.Context(), "https://ingest.example"))
			provider, source, _ := captureFileProvider(t, "first\n")
			c := New(store)
			base, err := c.Capture(t.Context(), provider, source)
			require.NoError(t, err)
			commit := rawsync.CommitResult{ManifestID: strings.Repeat("a", 64), Receipt: strings.Repeat("b", 64), Generation: 1}
			if ack {
				_, found, err := store.FinalizeNextManifest(t.Context(), "device-a")
				require.NoError(t, err)
				require.True(t, found)
				require.NoError(t, store.BindFinalizedCommit(t.Context(), "device-a", base.CaptureID, commit))
				_, err = store.AcknowledgeGeneration(t.Context(), "device-a", base.CaptureID, commit)
				require.NoError(t, err)
			}
			_, err = store.BeginBackfill(t.Context(), rawcheckpoint.BackfillRunSpec{RunID: "run-a", DeviceID: "device-a", Destination: "https://ingest.example", Providers: []parser.AgentType{parser.AgentClaude}, Roots: []rawcheckpoint.BackfillSelection{{Provider: parser.AgentClaude, ConfiguredRootID: base.Source.ConfiguredRootID}}})
			require.NoError(t, err)
			got, err := c.CaptureForBackfill(t.Context(), provider, source, "run-a")
			require.NoError(t, err)
			require.Equal(t, StatusUnchanged, got.Status)
			require.Equal(t, base.CaptureID, got.CaptureID)
			member, found, err := store.BackfillSource(t.Context(), "run-a", base.Source)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, base.CaptureID, member.CaptureID)
			if ack {
				require.Equal(t, commit.Receipt, member.Receipt)
				require.Equal(t, "acknowledged", member.Status)
			} else {
				require.Empty(t, member.Receipt)
				require.Equal(t, "pending", member.Status)
			}
		})
	}
}

func TestSourceLimitRejectsCompanionsBeforeQueueAndAllowsShrink(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, _ := openCapturerTestStore(t, 1<<20)
	require.NoError(t, store.SetDevice(ctx, "device-a"))
	provider, source, path := captureFileProvider(t, "one\n")
	companion := path + ".sidecar"
	require.NoError(t, os.WriteFile(companion, []byte("four"), 0o600))
	provider.plan.Entries = append(provider.plan.Entries, parser.RawCaptureEntry{
		Path: "project/session.jsonl.sidecar", LocalPath: companion,
	})
	root, err := store.ResolveConfiguredRoot(ctx, parser.AgentClaude, provider.plan.ConfiguredRoot)
	require.NoError(t, err)
	_, err = store.BeginBackfill(ctx, rawcheckpoint.BackfillRunSpec{
		RunID: "run-a", DeviceID: "device-a", Destination: "https://ingest.example",
		Providers: []parser.AgentType{parser.AgentClaude},
		Roots:     []rawcheckpoint.BackfillSelection{{Provider: parser.AgentClaude, ConfiguredRootID: root.ID}},
	})
	require.NoError(t, err)

	c := New(store)
	c.MaxSourceBytes = 7
	watch, err := c.Capture(ctx, provider, source)
	require.NoError(t, err)
	require.Equal(t, StatusRejected, watch.Status)
	result, err := c.CaptureForBackfill(ctx, provider, source, "run-a")
	require.NoError(t, err)
	require.Equal(t, StatusRejected, result.Status)
	_, bound, err := store.BackfillSource(ctx, "run-a", result.Source)
	require.NoError(t, err)
	require.False(t, bound)
	_, queued, err := store.NextGeneration(ctx)
	require.NoError(t, err)
	require.False(t, queued)
	usage, err := store.OutboxUsage(ctx)
	require.NoError(t, err)
	require.Zero(t, usage.UsedBytes)
	require.Zero(t, usage.ReservedBytes)

	require.NoError(t, os.WriteFile(companion, []byte("now"), 0o600))
	result, err = c.CaptureForBackfill(ctx, provider, source, "run-a")
	require.NoError(t, err)
	require.Equal(t, StatusCaptured, result.Status)
	generation, queued, err := store.NextGeneration(ctx)
	require.NoError(t, err)
	require.True(t, queued)
	require.Equal(t, result.CaptureID, generation.CaptureID)
	require.Len(t, generation.Entries, 2)
}
