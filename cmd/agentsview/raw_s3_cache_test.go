package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
)

func TestRawS3CacheHelp(t *testing.T) {
	t.Parallel()
	help, err := executeCommand(newRootCommand(), "source", "raw", "s3-evict", "--help")
	require.NoError(t, err)
	assert.Contains(t, help, "--apply")
	assert.Contains(t, help, "--older-than")
	assert.Contains(t, help, "AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID")
	help, err = executeCommand(newRootCommand(), "source", "raw", "s3-cache", "--help")
	require.NoError(t, err)
	assert.NotContains(t, help, "--apply")
	help, err = executeCommand(newRootCommand(), "source", "raw", "s3-evict-native", "--help")
	require.NoError(t, err)
	assert.Contains(t, help, "--accept-single-copy")
	assert.Contains(t, help, "only copy")
	assert.Contains(t, help, rawS3Checkpoint)
}

func TestRawS3CacheRequiresIndependentReader(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=synthetic-verifier/")
		assert.Contains(t, r.Header.Get("Authorization"), "/us-east-1/s3/")
		assert.Equal(t, "synthetic-verifier-token", r.Header.Get("X-Amz-Security-Token"))
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodGet:
			_, _ = io.WriteString(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
		default:
			assert.Failf(t, "unexpected verifier request", "method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	restoreUnsetEnv(t, rawS3KeyFile)
	restoreUnsetEnv(t, rawS3Checkpoint)
	t.Setenv("AWS_S3_ENDPOINT", server.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_SESSION_TOKEN", "synthetic-writer-token")
	t.Setenv("AGENTSVIEW_S3_VERIFY_SESSION_TOKEN", "synthetic-verifier-token")
	t.Setenv("AWS_ACCESS_KEY_ID", "synthetic-writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "synthetic-secret")
	t.Setenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID", "")
	t.Setenv("AGENTSVIEW_S3_VERIFY_SECRET_ACCESS_KEY", "")
	dir := t.TempDir()
	args := []string{"source", "raw", "s3-evict", dir, "--s3-bucket", "example-archive", "--allow-insecure-http", "--apply"}
	_, err := executeCommand(newRootCommand(), args...)
	require.ErrorContains(t, err, "AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID")
	t.Setenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID", "synthetic-writer")
	t.Setenv("AGENTSVIEW_S3_VERIFY_SECRET_ACCESS_KEY", "synthetic-verifier-secret")
	_, err = executeCommand(newRootCommand(), args...)
	require.ErrorContains(t, err, "distinct")
	t.Setenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID", "synthetic-verifier")
	reader, _, err := openRawS3Verifier(t.Context(), "example-archive", true)
	require.NoError(t, err)
	assert.True(t, reader.ReadOnly())
	keys := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, raws3.GenerateKeys(t.Context(), keys))
	t.Setenv(rawS3KeyFile, filepath.Join(keys, "writer.json"))
	_, err = executeCommand(newRootCommand(), args...)
	require.ErrorContains(t, err, "reader or recovery")
	t.Setenv(rawS3KeyFile, filepath.Join(keys, "reader.json"))
	_, err = executeCommand(newRootCommand(), append(args, "--older-than", "0")...)
	require.ErrorContains(t, err, "--older-than")
}

func TestRawS3CacheRejectsEmptyManifest(t *testing.T) {
	t.Parallel()
	for _, evict := range []bool{false, true} {
		cmd := newRawS3Cache(evict)
		args := []string{t.TempDir(), "--manifest", ""}
		if evict {
			args = append(args, "--apply")
		}
		cmd.SetArgs(args)
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "--manifest cannot be empty")
	}
}

func TestNativeEvictionRequiresExplicitAcceptance(t *testing.T) {
	dir := testDataDir(t)
	dbPath := rawSyncCheckpointPath(dir)
	require.NoError(t, os.Mkdir(filepath.Dir(dbPath), 0o700))
	require.NoError(t, os.WriteFile(dbPath, nil, 0o600))
	t.Setenv(rawS3KeyFile, filepath.Join(dir, "reader.json"))
	t.Setenv(rawS3Checkpoint, filepath.Join(dir, "history.checkpoint"))
	t.Setenv("AGENTSVIEW_S3_ACCEPT_SINGLE_COPY", "true")
	t.Setenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID", "")
	for _, flags := range [][]string{
		{"--apply"},
		{"--apply", "--accept-single-copy=false"},
		{"--apply=false", "--accept-single-copy"},
		{"--accept-single-copy"},
		{"--recover", "--accept-single-copy"},
	} {
		args := append([]string{"--s3-bucket", "example-archive", "--provider", "claude"}, flags...)
		_, err := executeCommand(newRawS3EvictNative(), args...)
		require.ErrorContains(t, err, "--accept-single-copy", "flags %v", flags)
	}
	assert.NoDirExists(t, filepath.Join(dir, "s3-native-eviction"))
	assert.NoFileExists(t, dbPath+".rawcheckpoint.lock")
}

func TestRawS3RejectsEmptyTargets(t *testing.T) {
	t.Parallel()
	_, err := executeCommand(newRootCommand(), "source", "raw", "backfill", "--s3-bucket=")
	require.ErrorContains(t, err, "--s3-bucket cannot be empty")
	for _, opts := range [][]string{
		{"--apply", "--accept-single-copy", "--manifest=", "--s3-bucket", "example", "--provider", "claude"},
		{"--apply", "--accept-single-copy", "--recover"},
		{"--apply", "--accept-single-copy", "--s3-bucket", "example"},
		{"--apply", "--accept-single-copy", "--provider", "codex"},
		{"--apply", "--accept-single-copy", "--s3-bucket", "example", "--provider", "claude", "--older-than", "-1h"},
	} {
		cmd := newRawS3EvictNative()
		cmd.SetArgs(opts)
		require.Error(t, cmd.ExecuteContext(t.Context()))
	}
}

func TestRawS3RecoveryHint(t *testing.T) {
	t.Parallel()
	root := newRootCommand()
	for _, name := range []string{"s3-snapshot", "s3-evict-native", "s3-restore", "backfill"} {
		cmd, _, err := root.Find([]string{"source", "raw", name})
		require.NoError(t, err)
		if name == "backfill" {
			require.Contains(t, commandRecoveryHint(cmd), "AGENTSVIEW_RAW_SYNC_URL")
			require.NoError(t, cmd.Flags().Set("s3-bucket", "example-history"))
		}
		require.Equal(t, "raw-s3", recoveryCommandName(cmd))
		require.NotContains(t, commandRecoveryHint(cmd), "AGENTSVIEW_RAW_SYNC_URL")
	}
}
