package rawupload

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
)

type transportHTTPError int

func (transportHTTPError) Error() string         { return "access denied with private path" }
func (s transportHTTPError) HTTPStatusCode() int { return int(s) }

func TestUploaderCanRetryAfterAuthorizationRefresh(t *testing.T) {
	t.Parallel()
	for _, code := range []int{401, 403, 503} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 8, 27, 12, 0, 0, 0, time.UTC)
			store, _ := queuedUploadTestGenerationWithNow(t, func() time.Time { return now })
			transport := &uploadTransportStub{
				uploaded:  make(map[rawsync.ObjectRef]string),
				commitErr: fmt.Errorf("remote: %w", transportHTTPError(code)),
			}
			u := New(store, transport, "device-a")
			u.now = func() time.Time { return now }
			_, found, err := u.UploadNext(t.Context())
			require.True(t, found)
			if code == 503 {
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrAuthorization)
			} else {
				require.ErrorIs(t, err, ErrAuthorization)
			}
			require.NotErrorIs(t, err, ErrPermanentFailure)
			status, statusErr := store.ClientStatus(t.Context())
			require.NoError(t, statusErr)
			class := rawcheckpoint.GenerationFailureAuthorization
			if code == 503 {
				class = rawcheckpoint.GenerationFailureTransient
			}
			require.Equal(t, 1, status.UploadFailures[class])
			require.NotNil(t, status.RetryAt)
			_, found, err = u.UploadNext(t.Context())
			require.NoError(t, err)
			require.False(t, found)
			transport.commitErr = nil
			transport.commit = rawsync.CommitResult{ManifestID: strings.Repeat("a", 64), Receipt: strings.Repeat("b", 64), Generation: 1, Created: true}
			now = now.Add(transientRetryDelay)
			_, found, err = u.UploadNext(t.Context())
			require.NoError(t, err)
			require.True(t, found)
			status, statusErr = store.ClientStatus(t.Context())
			require.NoError(t, statusErr)
			require.Empty(t, status.UploadFailures)
		})
	}
}
