package s3reader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/poller"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/sync"
)

// Progress reports local revisions and visible session IDs without contacting storage.
func Progress(ctx context.Context, cfg config.Config, database *db.DB) (map[string]map[string]db.S3Progress, error) {
	states := make(map[string]map[string]db.S3Progress, len(cfg.S3Readers))
	for _, source := range cfg.S3Readers {
		state, err := database.S3ReaderProgress(ctx, source.Name)
		if err != nil {
			return nil, err
		}
		states[source.Name] = state
	}
	return states, nil
}

// RefreshAll gives each reader a separate time budget and reports partial progress.
func RefreshAll(ctx context.Context, cfg config.Config, database *db.DB) ([]Report, error) {
	var reports []Report
	var failures []error
	for _, source := range cfg.S3Readers {
		if ctx.Err() != nil {
			return reports, ctx.Err()
		}
		report, err := Refresh(ctx, cfg, source, database, nil)
		reports = append(reports, report)
		if err != nil {
			failures = append(failures, fmt.Errorf("S3 reader %q: %w", source.Name, err))
		}
	}
	return reports, errors.Join(failures...)
}

// Ingestion supplies live provider roots and accounts for polls deferred by idle.
type Ingestion interface {
	Config() config.Config
	S3Ready(name string) <-chan struct{}
	S3Finished(name string, success bool)
}

// Jobs gives each subscription its own cooldown and retry schedule. Limit
// catalogs in flight without forcing all readers to wait for one slow bucket.
func Jobs(ingestion Ingestion, database *db.DB, engine *sync.Engine, emitter sync.Emitter, beginWork func() (func(), bool)) []poller.Job {
	slots := make(chan struct{}, 2)
	var jobs []poller.Job
	for _, source := range ingestion.Config().S3Readers {
		var memo raws3.PollMemo
		jobs = append(jobs, poller.Job{
			Name: "s3-archive-reader-" + source.Name, Interval: 5 * time.Minute,
			Jitter: 15 * time.Second, RunAtStart: true,
			Ready: func() <-chan struct{} { return ingestion.S3Ready(source.Name) },
			Run: func(ctx context.Context) error {
				select {
				case slots <- struct{}{}:
					defer func() { <-slots }()
				case <-ctx.Done():
					return ctx.Err()
				}
				done, ok := beginWork()
				if !ok {
					return context.Canceled
				}
				defer done()
				report, err := refreshWithin(ctx, ingestion.Config(), source, database, engine, refreshLimit, &memo)
				ingestion.S3Finished(source.Name, err == nil)
				if report.Indexed > 0 && emitter != nil {
					emitter.Emit("sessions")
				}
				if err != nil && ctx.Err() == nil {
					// Never send storage diagnostics or object IDs to the daemon log.
					return fmt.Errorf("%s, run agentsview source raw s3-status --health", report.Warning())
				}
				return ctx.Err()
			},
		})
	}
	return jobs
}
