package s3reader

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestOpenS3Reader(t *testing.T) {
	keys := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, raws3.GenerateKeys(t.Context(), keys))
	t.Setenv("AGENTSVIEW_S3_KEY_FILE", filepath.Join(keys, "writer.json"))
	t.Setenv("AGENTSVIEW_S3_CHECKPOINT", "writer-only")
	t.Setenv("AWS_ACCESS_KEY_ID", "wrong-credential")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wrong-secret")
	t.Setenv("READ_AWS_SECRET_ACCESS_KEY", "synthetic")
	t.Setenv("READ_AWS_SESSION_TOKEN", "session")
	t.Setenv("READ_AWS_ACCESS_KEY_ID", "")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=reader")
		assert.Equal(t, "session", r.Header.Get("X-Amz-Security-Token"))
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodGet:
			assert.Equal(t, "2", r.URL.Query().Get("list-type"))
			_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>`)
		default:
			assert.Fail(t, "reader attempted an unexpected HTTP method", r.Method)
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(server.Close)
	cfg := config.S3Reader{
		Name: "laptop", Endpoint: server.URL, Bucket: "archive-demo",
		CredentialsPrefix: "READ_", AllowPlaintext: true, AllowInsecureHTTP: true,
	}
	_, _, err := Open(t.Context(), cfg)
	require.ErrorContains(t, err, "READ_AWS_ACCESS_KEY_ID")
	t.Setenv("READ_AWS_ACCESS_KEY_ID", "reader")
	store, binding, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	require.True(t, store.ReadOnly())
	require.Len(t, binding, 64)
	_, err = store.Catalog(t.Context())
	require.NoError(t, err)
	digest := sha256.Sum256([]byte("x"))
	ref := rawsync.ObjectRef{SHA256: hex.EncodeToString(digest[:]), Length: 1}
	require.Error(t, store.UploadObject(t.Context(), "claude", ref, strings.NewReader("x")))

	t.Setenv("READ_AWS_ACCESS_KEY_ID", "reader-rotated")
	cfg.Endpoint += "/"
	_, rotated, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	assert.Equal(t, binding, rotated)
	cfg.Bucket = "other-bucket"
	_, other, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	assert.NotEqual(t, binding, other)
	cfg.Bucket = "archive-demo"
	cfg.AllowPlaintext = false
	cfg.KeyFile = filepath.Join(keys, "writer.json")
	_, _, err = Open(t.Context(), cfg)
	require.ErrorContains(t, err, "reader or recovery key")
	cfg.KeyFile = filepath.Join(keys, "reader.json")
	store, encrypted, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	assert.True(t, store.ReadOnly())
	assert.NotEqual(t, binding, encrypted)
	cfg.KeyFile = filepath.Join(keys, "recovery.json")
	cfg.Checkpoint = filepath.Join(keys, "missing")
	store, recovery, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	assert.Equal(t, encrypted, recovery)
	_, err = store.Catalog(t.Context())
	require.ErrorContains(t, err, "checkpoint")

	otherKeys := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, raws3.GenerateKeys(t.Context(), otherKeys))
	cfg.KeyFile = filepath.Join(otherKeys, "reader.json")
	_, changed, err := Open(t.Context(), cfg)
	require.NoError(t, err)
	assert.NotEqual(t, encrypted, changed)
}
