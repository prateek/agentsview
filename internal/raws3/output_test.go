package raws3

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/safefileio"
)

func TestS3KeySetPublication(t *testing.T) {
	t.Parallel()
	for _, fail := range []string{"reader.json", "writer.json"} {
		t.Run(fail, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := filepath.Join(t.TempDir(), "keys")
			fault := errors.New("key write interrupted")
			err := publishDirectory(ctx, dir, func(stage string) error {
				return writeKeys(ctx, stage, func(name string) (*os.File, error) {
					if filepath.Base(name) == fail {
						require.FileExists(t, filepath.Join(stage, "recovery.json"))
						require.NoDirExists(t, dir)
						return nil, fault
					}
					return safefileio.CreatePrivateFile(name)
				})
			})
			require.ErrorIs(t, err, fault)
			require.NoDirExists(t, dir)
			require.NoDirExists(t, outputScratch(dir))

			require.NoError(t, GenerateKeys(ctx, dir))
			writer := filepath.Join(dir, "writer.json")
			original, err := os.ReadFile(writer)
			require.NoError(t, err)
			for _, name := range []string{"writer.json", "reader.json", "recovery.json"} {
				_, err := readKeys(ctx, filepath.Join(dir, name))
				require.NoError(t, err)
			}
			require.ErrorIs(t, GenerateKeys(ctx, dir), os.ErrExist)
			current, err := os.ReadFile(writer)
			require.NoError(t, err)
			require.Equal(t, original, current)
		})
	}
}

func TestS3OutputCancellationAndExclusion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dest := filepath.Join(t.TempDir(), "out")
	err := publishDirectory(ctx, dest, func(tree string) error {
		file := filepath.Join(tree, "original.jsonl")
		require.NoError(t, os.WriteFile(file, []byte("synthetic"), 0o600))
		otherErr := publishDirectory(t.Context(), dest, func(string) error {
			require.FailNow(t, "concurrent operation acquired an active stage")
			return nil
		})
		require.ErrorContains(t, otherErr, "another S3 operation")
		require.FileExists(t, file)
		cancel()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NoDirExists(t, dest)
	require.NoDirExists(t, outputScratch(dest))
}

func TestS3RestoreSyncBeforePublication(t *testing.T) {
	t.Parallel()
	for _, fail := range []bool{false, true} {
		name := "complete"
		if fail {
			name = "directory sync failed"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dest := filepath.Join(t.TempDir(), "restored")
			fault := errors.New("directory sync failed")
			var order []string
			err := publishDirectory(t.Context(), dest, func(tree string) error {
				root := filepath.Join(tree, "claude", "projects")
				require.NoError(t, os.MkdirAll(root, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(root, "test.jsonl"), []byte("{}"), 0o400))
				return syncRestoreDirs(t.Context(), tree, func(dir string) error {
					require.NoDirExists(t, dest)
					rel, err := filepath.Rel(tree, dir)
					require.NoError(t, err)
					order = append(order, filepath.ToSlash(rel))
					if fail && rel == "claude" {
						return fault
					}
					return nil
				})
			})
			if fail {
				require.ErrorIs(t, err, fault)
				require.Equal(t, []string{"claude/projects", "claude"}, order)
				require.NoDirExists(t, dest)
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"claude/projects", "claude", "."}, order)
				require.FileExists(t, filepath.Join(dest, "claude", "projects", "test.jsonl"))
			}
			require.NoDirExists(t, outputScratch(dest))
		})
	}
}

func TestS3RestoreReclaimsInterruptedOutput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, _ := historyStore(t)
	_, err := store.CommitManifest(ctx, putHistoryFile(t, store, "one", "", "replacement"))
	require.NoError(t, err)

	parent := t.TempDir()
	dest := filepath.Join(parent, "out")
	stage := outputScratch(dest)
	require.NoError(t, prepareOutput(ctx, stage))
	// A crash can interrupt either materialization or linking the final tree.
	for _, part := range []string{"tree", "agentsview-raw-123"} {
		dir := filepath.Join(stage, part)
		require.NoError(t, os.Mkdir(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "old.jsonl"), []byte("old"), 0o600))
	}
	other := filepath.Join(parent, ".agentsview-s3-unrelated")
	require.NoError(t, os.Mkdir(other, 0o700))
	keep := filepath.Join(other, "notes")
	require.NoError(t, os.WriteFile(keep, []byte("keep"), 0o600))

	report, err := store.Restore(ctx, dest, "")
	require.NoError(t, err)
	require.True(t, report.Verified)
	require.NoDirExists(t, stage)
	require.NoFileExists(t, filepath.Join(dest, "old.jsonl"))
	got, err := os.ReadFile(filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl"))
	require.NoError(t, err)
	require.Equal(t, "replacement", string(got))
	require.FileExists(t, keep)
}

func TestS3OutputRefusesUnownedScratch(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "keys")
	stage := outputScratch(dir)
	require.NoError(t, prepareOutput(t.Context(), stage))
	keep := filepath.Join(stage, "tree")
	require.NoError(t, os.WriteFile(keep, []byte("keep"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(stage, ".owner"), []byte("wrong"), 0o600))
	require.ErrorContains(t, GenerateKeys(t.Context(), dir), "unexpected S3 staging directory")
	require.NoDirExists(t, dir)
	require.FileExists(t, keep)
}
