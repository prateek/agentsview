package s3reader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/poller"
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
func RefreshAll(ctx context.Context, cfg config.Config, database *db.DB, engine *sync.Engine, emitter sync.Emitter) ([]Report, error) {
	var reports []Report
	var failures []error
	for _, source := range cfg.S3Readers {
		if ctx.Err() != nil {
			return reports, ctx.Err()
		}
		report, err := Refresh(ctx, cfg, source, database, engine)
		reports = append(reports, report)
		if report.Indexed > 0 && emitter != nil {
			emitter.Emit("sessions")
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("S3 reader %q: %w", source.Name, err))
		}
	}
	return reports, errors.Join(failures...)
}

// Ingestion supplies the running provider roots and idle state.
type Ingestion interface {
	Active() bool
	Config() config.Config
}

// Job follows configured archives while local ingestion is enabled.
func Job(ingestion Ingestion, database *db.DB, engine *sync.Engine, emitter sync.Emitter, beginWork func() (func(), bool)) poller.Job {
	return poller.Job{Name: "s3-archive-readers", Interval: 5 * time.Minute, Jitter: 15 * time.Second, RunAtStart: true, Run: func(ctx context.Context) error {
		if !ingestion.Active() {
			return nil
		}
		done, ok := beginWork()
		if !ok {
			return nil
		}
		defer done()
		_, err := RefreshAll(ctx, ingestion.Config(), database, engine, emitter)
		// Scheduler errors can reach logs. Keep object identifiers, paths
		// and provider diagnostics in the explicit local refresh only.
		if err != nil && ctx.Err() == nil {
			return errors.New("S3 archive refresh incomplete, run source raw s3-status to inspect progress")
		}
		return ctx.Err()
	}}
}
