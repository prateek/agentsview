package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourcePublishRequiresDestination(t *testing.T) {
	cmd := newSourcePublishCommand()
	cmd.SetArgs([]string{"local-id", "--json"})
	require.ErrorContains(t, cmd.Execute(), "--to is required")
}
