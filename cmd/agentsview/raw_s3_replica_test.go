package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"go.kenn.io/agentsview/internal/s3protect"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
)

func TestNativeReplicaSetup(t *testing.T) {
	restoreUnsetEnv(t, rawS3KeyFile)
	restoreUnsetEnv(t, rawS3Checkpoint)
	t.Setenv("AWS_S3_ENDPOINT", "https://storage.example:443/")
	t.Setenv("AWS_ACCESS_KEY_ID", "synthetic-writer")
	t.Setenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID", "synthetic-verifier")
	for _, key := range []string{"ENDPOINT", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "REGION"} {
		t.Setenv("AGENTSVIEW_S3_REPLICA_"+key, "")
	}

	replica, err := openNativeReplica(t.Context(), "example-archive", false, false)
	require.NoError(t, err)
	assert.Nil(t, replica)
	_, err = openNativeReplica(t.Context(), "example-archive", false, true)
	require.ErrorContains(t, err, "AGENTSVIEW_S3_REPLICA_ENDPOINT")
	t.Setenv("AGENTSVIEW_S3_REPLICA_ENDPOINT", "https://replica.example")
	_, err = openNativeReplica(t.Context(), "example-archive", false, false)
	require.ErrorContains(t, err, "AGENTSVIEW_S3_REPLICA_ACCESS_KEY_ID")
	t.Setenv("AGENTSVIEW_S3_REPLICA_SECRET_ACCESS_KEY", "synthetic-secret")
	for _, id := range []string{"synthetic-writer", "synthetic-verifier"} {
		t.Setenv("AGENTSVIEW_S3_REPLICA_ACCESS_KEY_ID", id)
		_, err = openNativeReplica(t.Context(), "example-archive", false, true)
		require.ErrorContains(t, err, "distinct")
	}

	t.Setenv("AGENTSVIEW_S3_REPLICA_ACCESS_KEY_ID", "synthetic-replica")
	for _, endpoint := range []string{"https://STORAGE.example/", "https://storage.example.:0443"} {
		t.Setenv("AGENTSVIEW_S3_REPLICA_ENDPOINT", endpoint)
		_, err = openNativeReplica(t.Context(), "example-archive", false, true)
		require.ErrorContains(t, err, "must differ")
	}
	t.Setenv("AGENTSVIEW_S3_REPLICA_ENDPOINT", "https://replica.example?secret")
	_, err = openNativeReplica(t.Context(), "example-archive", false, true)
	require.ErrorContains(t, err, "invalid AGENTSVIEW_S3_REPLICA_ENDPOINT")
	assert.NotContains(t, err.Error(), "secret")

	t.Setenv("AGENTSVIEW_S3_REPLICA_ENDPOINT", "https://replica.example")
	keys := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, raws3.GenerateKeys(t.Context(), keys))
	t.Setenv(rawS3Checkpoint, filepath.Join(keys, "history.checkpoint"))
	t.Setenv(rawS3KeyFile, filepath.Join(keys, "writer.json"))
	_, err = openNativeReplica(t.Context(), "example-archive", false, true)
	require.ErrorContains(t, err, "reader or recovery")
}

func TestNativeReplicaIndependentReaders(t *testing.T) {
	restoreUnsetEnv(t, rawS3KeyFile)
	restoreUnsetEnv(t, rawS3Checkpoint)
	t.Setenv("AWS_ACCESS_KEY_ID", "synthetic-writer")
	t.Setenv("AWS_SESSION_TOKEN", "synthetic-writer-token")
	t.Setenv("AWS_REGION", "us-east-1")
	newReader := func(role, region string) string {
		t.Helper()
		id := "synthetic-" + role
		token := id + "-token"
		prefix := "AGENTSVIEW_S3_" + role + "_"
		t.Setenv(prefix+"ACCESS_KEY_ID", id)
		t.Setenv(prefix+"SECRET_ACCESS_KEY", id+"-secret")
		t.Setenv(prefix+"SESSION_TOKEN", token)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Contains(t, r.Header.Get("Authorization"), "Credential="+id+"/")
			assert.Contains(t, r.Header.Get("Authorization"), "/"+region+"/s3/")
			assert.Equal(t, token, r.Header.Get("X-Amz-Security-Token"))
			switch r.Method {
			case http.MethodHead:
				assert.Equal(t, "/example-archive/agentsview-raw-mode-v1", r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			case http.MethodGet:
				assert.Equal(t, "/example-archive", r.URL.Path)
				_, _ = io.WriteString(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
			default:
				assert.Failf(t, "unexpected verifier request", "method %s", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	t.Setenv("AWS_S3_ENDPOINT", newReader("VERIFY", "us-east-1"))
	t.Setenv("AGENTSVIEW_S3_REPLICA_ENDPOINT", newReader("REPLICA", "us-west-2"))
	t.Setenv("AGENTSVIEW_S3_REPLICA_REGION", "us-west-2")

	primary, _, err := openRawS3Verifier(t.Context(), "example-archive", true)
	require.NoError(t, err)
	assert.True(t, primary.ReadOnly())
	_, err = openNativeReplica(t.Context(), "example-archive", false, true)
	require.ErrorContains(t, err, "requires HTTPS")
	replica, err := openNativeReplica(t.Context(), "example-archive", true, true)
	require.NoError(t, err)
	assert.True(t, replica.ReadOnly())
	assert.Equal(t, primary.Identity(), replica.Identity())
}

func TestNativeEndpointAliases(t *testing.T) {
	t.Parallel()
	for _, hosts := range [][]string{
		{"https://[::1]:8000", "https://localhost.:8000", "https://127.0.0.1:8000", "https://[::ffff:127.0.0.1]:8000"},
		{"https://bücher.example", "https://xn--bcher-kva.example"},
		{"https://[2001:db8::1]", "https://[2001:0db8:0:0:0:0:0:1]:443"},
	} {
		want, err := s3protect.EndpointIdentity(hosts[0])
		require.NoError(t, err)
		for _, alias := range hosts[1:] {
			got, err := s3protect.EndpointIdentity(alias)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
	}
}
