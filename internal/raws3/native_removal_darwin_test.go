package raws3_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/nativeevict"
	"go.kenn.io/agentsview/internal/raws3"
	"golang.org/x/sys/unix"
)

func TestEncryptedNativeRemoval(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		advance bool
	}{
		{name: "recover removed original"},
		{name: "head advances during scan", advance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			root, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			var fs unix.Statfs_t
			require.NoError(t, unix.Statfs(root, &fs))
			if unix.ByteSliceToString(fs.Fstypename[:]) != "apfs" || fs.Flags&unix.MNT_LOCAL == 0 {
				t.Skip("native eviction requires local APFS")
			}

			const original = "{\"message\":\"first\"}\n"
			path := filepath.Join(root, "one.jsonl")
			require.NoError(t, os.WriteFile(path, []byte(original), 0o600))
			writer, reader, recovery, _ := raws3.EncryptedStoreForTest(t)
			first, err := writer.CommitManifest(ctx, raws3.PutHistoryFileForTest(t, writer, "one", "", original))
			require.NoError(t, err)
			revs, err := reader.Catalog(ctx)
			require.NoError(t, err)
			require.Len(t, revs, 1)
			candidates := []nativeevict.Candidate{{Path: path, Revision: revs[0]}}
			policy := raws3.Retention{OlderThan: time.Nanosecond}
			rows, err := nativeevict.Run(ctx, reader, "", policy, first.ManifestID, candidates, nil)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "eligible", rows[0].Action)
			require.FileExists(t, path)

			journal := nativeevict.Journal(filepath.Join(root, "journal"))
			require.NoError(t, journal.Prepare(ctx, false))
			advance := tc.advance
			scan := func(ctx context.Context, _ string) ([]nativeevict.Candidate, error) {
				if advance {
					advance = false
					next := raws3.PutHistoryFileForTest(t, writer, "one", first.Receipt, original+"{}\n")
					_, err := writer.CommitManifest(ctx, next)
					require.NoError(t, err)
				}
				return candidates, nil
			}
			policy.Apply = true
			rows, err = nativeevict.Run(ctx, reader, journal, policy, first.ManifestID, candidates, scan)
			require.Len(t, rows, 1)
			if tc.advance {
				require.Error(t, err)
				require.Equal(t, "deferred", rows[0].Action)
				require.Contains(t, rows[0].Reason, "signed checkpoint does not pin")
				entries, err := os.ReadDir(string(journal))
				require.NoError(t, err)
				require.Empty(t, entries)
			} else {
				require.NoError(t, err)
				require.Equal(t, "removed", rows[0].Action)
				require.NoFileExists(t, path)
				dest := filepath.Join(root, "restored")
				report, err := recovery.Restore(ctx, dest, first.ManifestID)
				require.NoError(t, err)
				require.True(t, report.Verified)
				require.Equal(t, []string{first.ManifestID}, report.Selections)
				path = filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl")
			}
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, original, string(data))
		})
	}
}
