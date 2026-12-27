package httputil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseDestination(t *testing.T) {
	t.Parallel()
	for input, expected := range map[string]string{
		"https://S3.Example:443/My%2FBucket": "https://s3.example/My%2FBucket",
		"http://[::1]:80/key":                "http://[::1]/key",
		"http://localhost:08080/key":         "http://localhost:8080/key",
		"https://store:80/Case":              "https://store:80/Case",
	} {
		u, err := ParseDestination(input)
		require.NoError(t, err)
		assert.Equal(t, expected, u.String())
	}
	for _, input := range []string{"", "https://host:", "https://host:0", "https://host:65536", "ftp://host", "https://name:secret@host", "https://host?secret", "https://host#secret"} {
		_, err := ParseDestination(input)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "secret")
	}
}
