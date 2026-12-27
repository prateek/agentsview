package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/objectstore/s3"
)

func TestRawS3WatchOnlyDefersVerificationForBoundDestinations(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var mode atomic.Int32
	var requests, objectProbes atomic.Int32
	const (
		offline = iota
		incompatible
		online
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if !strings.HasSuffix(r.URL.Path, "/"+s3layout.ModeKey) {
			objectProbes.Add(1)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", `"f3a8d0c1234567890123456789012345"`)
		w.Header().Set("Last-Modified", "Mon, 08 Jun 2026 08:00:00 GMT")
		switch mode.Load() {
		case offline:
			w.WriteHeader(http.StatusForbidden)
		case incompatible:
			w.Header().Set("Content-Length", "4")
		case online:
			const marker = raws3.Prefix + "\n"
			w.Header().Set("Content-Length", strconv.Itoa(len(marker)))
			if r.Method == http.MethodGet {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(marker)-1, len(marker)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, marker)
			}
		}
	}))
	t.Cleanup(server.Close)
	app := config.Config{DataDir: t.TempDir(), AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {t.TempDir()}}}
	bucket := "watch-test"
	connection := func() rawSyncConnection {
		t.Helper()
		store, err := raws3.PrepareWatcher(ctx, s3.Config{
			Bucket: bucket, Endpoint: server.URL, Region: "us-east-1", AllowInsecureTransport: true,
			Credentials: credentials.NewStaticCredentialsProvider("synthetic", "synthetic", ""),
		}, "", "")
		require.NoError(t, err)
		return rawSyncConnection{
			Server: server.URL + "/" + bucket + "/" + raws3.Prefix, DeviceID: bucket,
			archive: &rawS3Archive{Store: store, providers: []string{"claude"}, allowFullContent: true},
		}
	}

	conn := connection()
	_, err := openRawSyncRuntime(ctx, app, conn, 8)
	require.Error(t, err)
	assert.Positive(t, requests.Load())
	db, err := rawcheckpoint.Open(ctx, rawSyncCheckpointPath(app.DataDir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.ErrorIs(t, db.CheckDestination(ctx, conn.Server), rawcheckpoint.ErrDestinationUnknown)
	require.NoError(t, db.Close())

	mode.Store(online)
	bound, err := openRawSyncRuntime(ctx, app, connection(), 8)
	require.NoError(t, err)
	t.Cleanup(func() { _ = bound.Close() })
	require.NoError(t, bound.Close())
	mode.Store(offline)
	requests.Store(0)

	other := connection()
	other.Server += "/other"
	_, err = openRawSyncRuntime(ctx, app, other, 8)
	require.ErrorIs(t, err, rawcheckpoint.ErrDestinationMismatch)
	conn = connection()
	rt, err := openRawSyncRuntime(ctx, app, conn, 8)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rt.Close()) })
	assert.Zero(t, requests.Load(), "capture can start without accessing the previously validated bucket")

	ref := rawsync.ObjectRef{SHA256: strings.Repeat("a", 64), Length: 1}
	_, err = conn.archive.MissingObjects(ctx, parser.AgentClaude, []rawsync.ObjectRef{ref})
	require.Error(t, err)
	mode.Store(incompatible)
	_, err = conn.archive.CopyObject(ctx, raws3.Prefix, ref, io.Discard)
	require.ErrorContains(t, err, "mode or writer mismatch")
	assert.Zero(t, objectProbes.Load(), "no object names disclosed to a mismatched destination")

	mode.Store(online)
	missing, err := conn.archive.MissingObjects(ctx, parser.AgentClaude, []rawsync.ObjectRef{ref})
	require.NoError(t, err)
	assert.Equal(t, []rawsync.ObjectRef{ref}, missing)
	assert.EqualValues(t, 1, objectProbes.Load())
}
