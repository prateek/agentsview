package parser

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublishS3Transcript(t *testing.T) {
	const dest = "s3://history/desk/raw/claude"
	const relative = "project/one.jsonl"
	for _, tc := range []struct {
		name, existing, status string
		fail                   bool
	}{
		{"new", "", "created", false},
		{"retry", "original", "unchanged", false},
		{"same length conflict", "replaced", "", true},
		{"longer conflict", "original and extra", "", true},
		{"shorter conflict", "orig", "", true},
		{"failed readback", "altered", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/history/desk/raw/claude/"+relative, r.URL.Path)
				switch r.Method {
				case http.MethodPut:
					assert.Equal(t, "*", r.Header.Get("If-None-Match"))
					assert.Empty(t, r.Header.Get("X-Amz-Checksum-Sha256"))
					buf, err := io.ReadAll(r.Body)
					assert.NoError(t, err)
					assert.Equal(t, "original", string(buf))
					if tc.existing != "" && tc.name != "failed readback" {
						w.WriteHeader(http.StatusPreconditionFailed)
						_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
					}
				case http.MethodGet:
					value := tc.existing
					if value == "" {
						value = "original"
					}
					_, _ = io.WriteString(w, value)
				default:
					t.Errorf("unexpected method %s", r.Method)
				}
			}))
			t.Cleanup(server.Close)
			t.Setenv("AWS_ACCESS_KEY_ID", "example")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_S3_ENDPOINT", server.URL)
			result, err := PublishS3Transcript(t.Context(), dest, AgentClaude, relative, []byte("original"))
			if tc.fail {
				require.ErrorContains(t, err, "different transcript")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, S3Publication{URI: dest + "/" + relative, Status: tc.status, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("original")))}, result)
		})
	}
}

func TestPublishS3TranscriptDestination(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	for _, dst := range []string{"s3://history/raw/claude", "s3://history/desk/raw/codex", "s3://history/a/../raw/claude", "s3://user@history/desk/raw/claude", "https://history/desk/raw/claude"} {
		_, err := PublishS3Transcript(t.Context(), dst, AgentClaude, "project/one.jsonl", nil)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "credentials")
	}
	const dest = "s3://history/desk/raw/claude"
	_, err := PublishS3Transcript(t.Context(), dest, AgentClaude, "project/one.jsonl", nil)
	require.ErrorContains(t, err, "credentials")
	t.Setenv("AWS_ACCESS_KEY_ID", "example")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
	t.Setenv("AWS_S3_ENDPOINT", "http://example.invalid")
	t.Setenv("AGENTSVIEW_ALLOW_INSECURE_S3_ENDPOINT", "true")
	_, err = PublishS3Transcript(t.Context(), dest, AgentClaude, "project/one.jsonl", nil)
	require.ErrorContains(t, err, "HTTPS")
}
