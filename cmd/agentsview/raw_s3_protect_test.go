package main

import (
	"bytes"
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/s3protect"
)

func TestRawS3ProtectStatusCheckpoint(t *testing.T) {
	var output bytes.Buffer
	status := func() error {
		output.Reset()
		cmd := newRawS3Protect()
		cmd.SilenceErrors = true
		cmd.SetOut(&output)
		cmd.SetArgs([]string{"status"})
		return cmd.ExecuteContext(t.Context())
	}

	restoreUnsetEnv(t, rawS3Checkpoint)
	require.ErrorContains(t, status(), "private verifier directory required")

	t.Setenv(rawS3Checkpoint, "")
	require.ErrorContains(t, status(), rawS3Checkpoint)
	var result s3protect.Result
	require.NoError(t, json.Unmarshal(output.Bytes(), &result))
	assert.False(t, result.Healthy)
	assert.Equal(t, "configuration", result.Stage)
}
