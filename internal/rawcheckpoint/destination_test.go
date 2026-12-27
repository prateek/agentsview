package rawcheckpoint

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
)

func TestResumeLegacyDestinationWithExplicitDefaultPort(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, root := openOutboxTestStore(t, 1<<20)
	require.NoError(t, store.SetDevice(ctx, "device-a"))
	spec := BackfillRunSpec{
		RunID: "run-a", DeviceID: "device-a", Destination: "https://storage.example/bucket/mode",
		Providers: []parser.AgentType{parser.AgentClaude},
		Roots:     []BackfillSelection{{Provider: parser.AgentClaude, ConfiguredRootID: root.ID}},
	}
	_, err := store.BeginBackfill(ctx, spec)
	require.NoError(t, err)
	const legacy = "https://storage.example:443/bucket/mode"
	_, err = store.db.ExecContext(ctx, "UPDATE outbox_config SET destination=? WHERE id=1", legacy)
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, "UPDATE backfill_runs SET destination=? WHERE run_id=?", legacy, spec.RunID)
	require.NoError(t, err)

	for _, destination := range []string{spec.Destination, "https://Storage.example:443/bucket/mode/"} {
		spec.Destination = destination
		require.NoError(t, store.CheckDestination(ctx, destination))
		require.NoError(t, store.EnsureDestination(ctx, destination))
		_, err = store.BeginBackfill(ctx, spec)
		require.NoError(t, err)
	}
	for _, destination := range []string{"https://storage.example:444/bucket/mode", "https://storage.example/bucket/other", "https://storage.example/Bucket/mode"} {
		require.ErrorIs(t, store.CheckDestination(ctx, destination), ErrDestinationMismatch)
		require.ErrorIs(t, store.EnsureDestination(ctx, destination), ErrDestinationMismatch)
	}
}
