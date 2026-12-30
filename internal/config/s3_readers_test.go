package config

import (
	"encoding/json/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/environ"
	"go.kenn.io/agentsview/internal/parser"
)

const testS3Reader = `[[s3_readers]]
name = "work-laptop"
bucket = "work-history"
endpoint = "https://Storage.example:443/"
`

func TestS3ReaderConfiguration(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	cfg := Config{env: environ.Of(map[string]string{
		"HOME": home, "USERPROFILE": home,
		"LAB_AWS_ACCESS_KEY_ID": "id", "LAB_AWS_SECRET_ACCESS_KEY": "secret",
		"LAB_AWS_SESSION_TOKEN": "token", "AWS_ACCESS_KEY_ID": "wrong-id",
	})}
	require.NoError(t, cfg.applyConfigTOML(testS3Reader+`
region = "auto"
key_file = "~/reader.json"
checkpoint = "~/checkpoint"
credentials_prefix = "LAB_"
`))
	require.Len(t, cfg.S3Readers, 1)
	r := cfg.S3Readers[0]
	assert.Equal(t, "https://storage.example", r.Endpoint)
	assert.Equal(t, "auto", r.Region)
	assert.Equal(t, filepath.Join(home, "reader.json"), r.KeyFile)
	assert.Equal(t, filepath.Join(home, "checkpoint"), r.Checkpoint)
	id, secret, token := r.Credentials()
	assert.Equal(t, "id", id)
	assert.Equal(t, "secret", secret)
	assert.Equal(t, "token", token)
	settings, err := json.Marshal(cfg)
	require.NoError(t, err)
	assert.NotContains(t, string(settings), "reader.json")
	assert.NotContains(t, string(settings), "work-history")
}

func TestS3ReaderRejectsUnsafeConfiguration(t *testing.T) {
	t.Parallel()
	plain := testS3Reader + "allow_plaintext = true\n"
	home := t.TempDir()
	env := environ.Of(map[string]string{"HOME": home, "USERPROFILE": home})
	for _, tc := range []struct{ name, input, problem string }{
		{"unknown field", plain + "access_key_id = 'secret'", "unknown S3 reader setting"},
		{"missing mode", testS3Reader, "allow_plaintext"},
		{"mixed modes", plain + "key_file = '/key'", "key_file"},
		{"checkpoint on plaintext", plain + "checkpoint = '/pin'", "checkpoint"},
		{"relative key", testS3Reader + "key_file = 'reader.json'", "must be absolute"},
		{"relative checkpoint", testS3Reader + "key_file = '~/reader.json'\ncheckpoint = '../pin'", "must be absolute"},
		{"invalid prefix", plain + "credentials_prefix = 'WRITER='", "credentials_prefix"},
		{"invalid bucket", strings.Replace(plain, "work-history", "bucket/path", 1), "bucket"},
		{"insecure remote", strings.Replace(plain, "https:", "http:", 1) + "allow_insecure_http = true", "HTTPS"},
		{"legacy local", strings.Replace(plain, "work-laptop", "local", 1), "name"},
		{"local alias", "local_machine_name = 'WORK-LAPTOP'\n" + plain, "conflicting"},
		{"host prefix", "[[remote_hosts]]\nhost = 'work-laptop'\n" + plain, "conflicting"},
		{"source machine", "[[session_sources]]\nmachine = 'work-laptop'\n" + plain, "conflicting"},
		{"duplicate name", plain + strings.Replace(plain, "work-history", "other-history", 1), "duplicate"},
		{"duplicate destination", plain + strings.NewReplacer("work-laptop", "other", "Storage.example:443/", "storage.example").Replace(plain), "destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{env: env}
			require.ErrorContains(t, cfg.applyConfigTOML(tc.input), tc.problem)
		})
	}
	for _, label := range []string{"all", "localhost", "hosted", "ABC", "host~host", "a/b", strings.Repeat("a", 32)} {
		var cfg Config
		require.ErrorContains(t, cfg.applyConfigTOML(strings.Replace(plain, "work-laptop", label, 1)), "name")
	}
	for _, endpoint := range []string{"https://id:secret@store", "https://store/path", "https://store?secret", "https://store#x", "https://store:", "https://store:65536", "http://127.0.0.1"} {
		var cfg Config
		err := cfg.applyConfigTOML(strings.Replace(plain, "https://Storage.example:443/", endpoint, 1))
		require.ErrorContains(t, err, "endpoint")
		assert.NotContains(t, err.Error(), "secret")
	}
	cfg := Config{AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {"s3://other/work-laptop/raw/claude"}}}
	require.ErrorContains(t, cfg.applyConfigTOML(plain), "conflicting")
}
