package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/apiclient"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/poller"
	"go.kenn.io/agentsview/internal/s3reader"
)

func TestIdleWakeSharesS3Retry(t *testing.T) {
	t.Parallel()
	f := newIngestionLifecycleFixture(t)
	pauseAfterStartup(t, f.ingestion)
	f.ingestion.mu.Lock()
	f.ingestion.catchupBudget = time.Hour
	f.ingestion.mu.Unlock()
	f.ingestion.S3Finished("laptop", false)
	gate := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	s := poller.Start(ctx, poller.Job{
		Name: "laptop", Interval: time.Hour, RunAtStart: true,
		Ready: func() <-chan struct{} {
			ready := f.ingestion.S3Ready("laptop")
			close(gate)
			return ready
		},
		Run: func(ctx context.Context) error {
			attempts.Add(1)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				f.ingestion.S3Finished("laptop", true)
				return nil
			}
		},
	})
	t.Cleanup(func() { cancel(); s.Wait() })
	select {
	case <-gate:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "S3 retry did not reach idle gate")
	}
	require.Zero(t, attempts.Load())
	results := make(chan bool, 10)
	for range cap(results) {
		go func() { results <- f.ingestion.EnsureFresh(t.Context()) }()
	}
	require.Eventually(t, func() bool { return attempts.Load() > 0 }, 10*time.Second, 10*time.Millisecond)
	f.ingestion.applying.Wait()
	assert.True(t, f.ingestion.Pending(), "completed local work still owes the S3 poll")
	assert.Empty(t, results)
	close(release)
	for range cap(results) {
		select {
		case fresh := <-results:
			assert.True(t, fresh)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "wake did not release waiting readers")
		}
	}
	assert.False(t, f.ingestion.Pending())
	assert.Equal(t, int32(1), attempts.Load())
}

func TestS3WakeWarningUntilAllReadersRecover(t *testing.T) {
	t.Parallel()
	f := newIngestionLifecycleFixture(t)
	pauseAfterStartup(t, f.ingestion)
	wake := f.ingestion.S3Ready("laptop")
	require.NotNil(t, wake)
	require.Equal(t, wake, f.ingestion.S3Ready("studio"))
	ts := serveIngestionArchive(t, f.cfg, f.database, f.engine, f.ingestion)
	f.ingestion.mu.Lock()
	f.ingestion.catchupBudget = 100 * time.Millisecond //nolint:kennlint // deadlinetest: the deferred poll is held until the shared deadline expires
	f.ingestion.mu.Unlock()
	stale := func() string {
		h, _ := searchIngestionArchive(t, ts.URL, "retained")
		return h.Get(apiclient.ArchiveStaleHeader)
	}
	assert.Equal(t, "true", stale())
	select {
	case <-wake:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "S3 workers were never released")
	}
	f.ingestion.S3Finished("studio", true)
	f.ingestion.S3Finished("laptop", false)
	assert.Equal(t, "true", stale(), "a failed retry does not clear stale status")
	f.ingestion.S3Finished("laptop", true)
	assert.Empty(t, stale())
}

func TestS3JobsReportSubscriptionFailuresSeparately(t *testing.T) {
	t.Parallel()
	f := newIngestionLifecycleFixture(t)
	cfg := f.cfg
	for _, name := range []string{"laptop", "studio"} {
		cfg.S3Readers = append(cfg.S3Readers, config.S3Reader{
			Name: name, Bucket: "private-bucket-" + name, Endpoint: "https://storage.invalid",
			CredentialsPrefix: "MISSING_SYNTHETIC_", AllowPlaintext: true,
		})
	}
	f.ingestion.cfg.Store(&cfg)
	jobs := s3reader.Jobs(f.ingestion, f.database, f.engine, nil, f.tracker.BeginWork)
	require.Len(t, jobs, 2)
	assert.NotEqual(t, jobs[0].Name, jobs[1].Name)
	for i, j := range jobs {
		require.Nil(t, j.Ready())
		err := j.Run(t.Context())
		require.ErrorContains(t, err, cfg.S3Readers[i].Name)
		require.ErrorContains(t, err, "s3-status --health")
		assert.NotContains(t, err.Error(), "private-bucket")
		assert.NotContains(t, err.Error(), "storage.invalid")
		assert.NotContains(t, err.Error(), "MISSING_SYNTHETIC_")
	}
}
