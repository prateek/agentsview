package rawcheckpoint

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestClientStatusSeparatesBlockedAndRetryableUploads(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		class   GenerationFailureClass
		blocked int
	}{
		{GenerationFailureTransient, 0},
		{GenerationFailureAuthorization, 0},
		{GenerationFailureParentReceiptConflict, 1},
		{GenerationFailureCatalogFull, 1},
		{GenerationFailurePermanent, 1},
	} {
		t.Run(string(tc.class), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			store, root := openOutboxTestStore(t, 1<<20)
			require.NoError(t, store.SetDevice(ctx, "device-a"))
			ref := rawsync.ObjectRef{SHA256: abcObjectSHA256, Length: 3}
			installOutboxTestObject(t, store, ref, []byte("abc"))
			reservation, err := store.ReserveCapture(ctx, root.ID, 1795)
			require.NoError(t, err)
			gen := testCapturedGeneration(1, root, "", ref)
			require.NoError(t, store.CommitCapture(ctx, reservation.ID, gen))
			_, found, err := store.FinalizeNextManifest(ctx, "device-a")
			require.NoError(t, err)
			require.True(t, found)
			var retry time.Time
			if tc.blocked == 0 {
				retry = time.Now().Add(time.Hour)
			}
			require.NoError(t, store.RecordGenerationFailure(ctx, "device-a", gen.CaptureID, tc.class, retry))
			status, err := store.ClientStatus(ctx)
			require.NoError(t, err)
			assert.Equal(t, tc.blocked, status.PermanentFailures)
			assert.Equal(t, map[GenerationFailureClass]int{tc.class: 1}, status.UploadFailures)
		})
	}
}
