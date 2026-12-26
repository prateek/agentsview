package rawwatch

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestArchiveAuditorKeepsMissingSources(t *testing.T) {
	t.Parallel()
	for _, count := range []int{3, 257} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			root := t.TempDir()
			for i := range count {
				name := fmt.Sprintf("%03d.jsonl", i)
				require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(name), 0o600))
			}
			store, err := rawcheckpoint.Open(ctx, filepath.Join(t.TempDir(), "checkpoint.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			provider := newAuditProvider(root)
			auditor := NewArchiveAuditor(store, rawcapture.New(store), 3)
			t.Cleanup(auditor.Close)
			scan := func() {
				t.Helper()
				for range count*3 + 5 {
					result, err := auditor.AuditProvider(ctx, provider)
					require.NoError(t, err)
					require.LessOrEqual(t, result.Visited, 3)
					require.Zero(t, result.Tombstoned)
					if result.Complete {
						return
					}
				}
				require.FailNow(t, "bounded scan did not finish")
			}
			first, err := auditor.AuditProvider(ctx, provider)
			require.NoError(t, err)
			assert.LessOrEqual(t, first.Visited, 3)
			assert.LessOrEqual(t, provider.examinedEntries, 3)
			scan()
			require.NoError(t, os.Remove(filepath.Join(root, "000.jsonl")))
			scan()
			full, err := auditor.AuditProviderFull(ctx, provider)
			require.NoError(t, err)
			assert.Zero(t, full.Tombstoned)
			resolved, err := store.ResolveConfiguredRoot(ctx, parser.AgentClaude, root)
			require.NoError(t, err)
			latest, ok, err := store.CaptureBase(ctx, rawcheckpoint.SourceIdentity{
				Provider: parser.AgentClaude, ConfiguredRootID: resolved.ID, SourceKey: "000.jsonl",
			})
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, rawsync.ManifestSnapshot, latest.Kind)
		})
	}
}
