package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRawS3Keygen(t *testing.T) {
	t.Parallel()
	cmd := newRawS3Keygen()
	dest := filepath.Join(t.TempDir(), "archive")
	cmd.SetArgs([]string{dest})
	require.NoError(t, cmd.ExecuteContext(t.Context()))
	for _, file := range []string{"writer.json", "reader.json", "recovery.json"} {
		require.FileExists(t, filepath.Join(dest, file))
	}
}

func TestRawS3RejectsPlaintextFallback(t *testing.T) {
	t.Setenv(rawS3KeyFile, "")
	_, _, err := openRawS3(t.Context(), "bucket", false)
	require.ErrorContains(t, err, "AGENTSVIEW_S3_KEY_FILE")
	t.Setenv(rawS3KeyFile, "reader.json")
	t.Setenv(rawS3Checkpoint, "")
	_, _, err = openRawS3(t.Context(), "bucket", false)
	require.ErrorContains(t, err, "AGENTSVIEW_S3_CHECKPOINT")
	cmd := newSourcePublishCommand()
	cmd.SetArgs([]string{"session", "--to", "s3://bucket/writer/raw/claude"})
	require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "uploads plaintext")
}
