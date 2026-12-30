package s3reader

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"go.kenn.io/agentsview/internal/archivesource"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	syncer "go.kenn.io/agentsview/internal/sync"
)

const refreshLimit = 10 * time.Minute

type catalog interface {
	rawderive.ObjectStore
	Catalog(context.Context) ([]raws3.Revision, error)
	Identity() rawsync.AuthIdentity
}

type reader struct {
	cfg           config.Config
	name, binding string
	resumeAfter   string
	store         catalog
	database      *db.DB
	engine        *syncer.Engine
}

// Refresh follows only complete heads of a validated catalog. With no
// engine, the one-shot caller must own the local archive's writer lock.
func Refresh(ctx context.Context, cfg config.Config, source config.S3Reader, database *db.DB, engine *syncer.Engine) (Report, error) {
	return refreshWithin(ctx, cfg, source, database, engine, refreshLimit, nil)
}

// A stalled endpoint cannot hold the archive lock or starve other
// subscriptions indefinitely. Completed sources resume from SQLite.
func refreshWithin(ctx context.Context, cfg config.Config, source config.S3Reader, database *db.DB, engine *syncer.Engine, limit time.Duration, memo *raws3.PollMemo) (Report, error) {
	attempt := time.Now().UTC()
	report := Report{Machine: source.Name, AttemptedAt: attempt}
	if database == nil {
		return report.failure("status", errors.New("S3 refresh requires a local database"))
	}
	runCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	previous, err := readState(runCtx, database, source.Name)
	if err != nil {
		return report.failure("status", err)
	}
	r := reader{cfg: cfg, name: source.Name, database: database, engine: engine, resumeAfter: previous.ResumeAfter}
	store, binding, err := openReader(runCtx, source, memo)
	if err != nil {
		report, err = report.failure("open", err)
	} else {
		store.UseCatalogCache(cfg.DataDir)
		r.store, r.binding = store, binding
		report, err = r.refresh(runCtx)
		report.AttemptedAt = attempt
	}
	if report.LastVerifiedAt.IsZero() {
		report.LastVerifiedAt = previous.Report.LastVerifiedAt
	}
	// Keep the caller's cancellation but allow recording a timed-out pass.
	saveCtx, cancelSave := context.WithTimeout(ctx, 5*time.Second)
	defer cancelSave()
	state := refreshState{Report: report, ResumeAfter: r.resumeAfter}
	if saveErr := state.save(saveCtx, database); saveErr != nil {
		return report.failure("status", errors.Join(saveErr, err))
	}
	return report, err
}

func (r *reader) exclusive(ctx context.Context, fn func() error) error {
	if r.engine == nil {
		return fn()
	}
	return r.engine.RunExclusiveCtx(ctx, fn)
}

type pendingSource struct {
	rev         *raws3.Revision
	key, target string
}

func (r *reader) refresh(ctx context.Context) (Report, error) {
	report := Report{Machine: r.name}
	if err := CheckIsolation(ctx, r.cfg, scratchDir(r.cfg)); err != nil {
		return report.failure("isolation", err)
	}
	revisions, err := r.store.Catalog(ctx)
	if err != nil {
		return report.failure("catalog", fmt.Errorf("verifying archive catalog: %w", err))
	}
	heads := make(map[string]db.S3Head)
	history := make(map[string]db.S3Position, len(revisions))
	start := 0
	for i, rev := range revisions {
		key := raws3.SourceID(rev.Manifest)
		history[rev.ID] = db.S3Position{Source: key, Generation: rev.Generation}
		if rev.Latest {
			if key == r.resumeAfter {
				start = i + 1
			}
			heads[key] = db.S3Head{ID: rev.ID, Generation: rev.Generation}
		}
	}
	report.Sources = len(heads)
	var states map[string]db.S3State
	// Remember every observed head before parsing. A missing object, bad
	// parse or interruption must not make an older listing acceptable again.
	if err = r.exclusive(ctx, func() error {
		var observeErr error
		states, observeErr = r.database.ObserveS3Catalog(ctx, r.name, r.binding, heads, history)
		return observeErr
	}); err != nil {
		return report.failure("observe", err)
	}
	report.LastVerifiedAt = time.Now().UTC()
	var queue []pendingSource
	for i := range revisions {
		if err = ctx.Err(); err != nil {
			return report.failure("index", err)
		}
		idx := (start + i) % len(revisions)
		rev := &revisions[idx]
		if !rev.Latest {
			continue
		}
		key := raws3.SourceID(rev.Manifest)
		old, ok := states[key]
		if !ok || old.Observed != heads[key] {
			return report.failure("observe", errors.New("S3 observation does not match catalog"))
		}
		provider := rev.Manifest.Provider
		if !archivesource.SupportsProvider(provider) {
			report.Unsupported++
			if !slices.Contains(report.UnsupportedProviders, string(provider)) {
				report.UnsupportedProviders = append(report.UnsupportedProviders, string(provider))
			}
			continue
		}
		target, err := archivesource.CompletionTarget(string(provider), rev.ID, r.cfg)
		if err != nil {
			return report.failure("target", err)
		}
		if old.Indexed == rev.ID && old.Target == target {
			report.Unchanged++
			continue
		}
		queue = append(queue, pendingSource{rev, key, target})
	}
	slices.Sort(report.UnsupportedProviders)
	return r.indexPending(ctx, queue, states, report)
}

// Share the initial budget among sources. After a failed pass resume after the
// last attempted source and let the next one use the full budget if needed.
// Otherwise two large downloads could repeatedly expire at half the deadline.
func (r *reader) indexPending(ctx context.Context, queue []pendingSource, states map[string]db.S3State, report Report) (Report, error) {
	deadline, limited := ctx.Deadline()
	if !limited {
		deadline = time.Now().Add(refreshLimit)
	}
	budget := time.Until(deadline) / 2
	retry := r.resumeAfter != ""
	var firstErr error
	for i, item := range queue {
		if err := ctx.Err(); err != nil {
			return report.failure("index", err)
		}
		r.resumeAfter = item.key
		sourceDeadline := deadline
		if limited && i+1 < len(queue) && (!retry || i != 0) {
			sourceDeadline = time.Now().Add(budget)
		}
		sourceCtx, cancel := context.WithDeadline(ctx, sourceDeadline)
		err := r.index(sourceCtx, *item.rev, item.key, states[item.key], item.target)
		cancel()
		if err != nil {
			report.Failed++
			if firstErr == nil {
				firstErr = fmt.Errorf("revision %s: %w", item.rev.ID, err)
			}
			continue
		}
		report.Indexed++
	}
	if firstErr != nil {
		return report.failure("index", firstErr)
	}
	r.resumeAfter = ""
	report.Status = "ok"
	return report, nil
}

func (r *reader) index(ctx context.Context, rev raws3.Revision, source string, old db.S3State, target string) error {
	storedPath := db.S3SessionPath(r.name, source, rev.ID)
	var writes []db.SessionBatchWrite
	err := withFiles(ctx, r.cfg, r.store, rev, func(m rawsync.CanonicalManifest, tree *rawderive.Materialization) error {
		var parseErr error
		writes, parseErr = prepareWrites(ctx, r.cfg, r.name, storedPath, m, tree)
		return parseErr
	})
	if err != nil {
		return err
	}
	// Network, parsing and scratch cleanup are outside the engine mutex.
	return r.exclusive(ctx, func() error {
		return r.database.PublishS3Source(ctx, r.name, r.binding, source, old, target, writes)
	})
}

func scratchDir(cfg config.Config) string { return filepath.Join(cfg.DataDir, "s3-reader-scratch") }

func withFiles(ctx context.Context, cfg config.Config, store catalog, rev raws3.Revision, visit func(rawsync.CanonicalManifest, *rawderive.Materialization) error) error {
	manifest, err := rawsync.ValidateAndCanonicalize(store.Identity(), rev.Manifest, rawsync.DefaultManifestLimits())
	if err != nil {
		return err
	}
	if manifest.ManifestID != rev.ID || rev.Manifest.Kind != rawsync.ManifestSnapshot {
		return errors.New("invalid S3 archive revision")
	}
	return withScratch(ctx, cfg, func(base string) (err error) {
		maker := rawderive.Materializer{Store: store, BaseDir: base, MaxTotalBytes: raws3.MaxObjectBytes}
		tree, err := maker.Materialize(ctx, manifest)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, tree.Cleanup()) }()
		return visit(manifest, tree)
	})
}

// RevisionRef reads the exact archive reference stored with an indexed row.
func RevisionRef(session *db.Session) (source, id string, err error) {
	if session == nil || session.FilePath == nil {
		return "", "", errors.New("S3 materialization requires an indexed session")
	}
	source, id, ok := db.ParseS3SessionPath(session.Machine, *session.FilePath)
	if !ok {
		return "", "", errors.New("invalid S3 session reference")
	}
	return source, id, nil
}

// WithRevision selects the source recorded with the local search result.
// A later remote head never changes which native files this call installs.
func WithRevision(ctx context.Context, cfg config.Config, database *db.DB, session *db.Session, visit func(rawsync.CanonicalManifest, *rawderive.Materialization) error) error {
	ctx, cancel := context.WithTimeout(ctx, refreshLimit)
	defer cancel()
	if database == nil {
		return errors.New("S3 materialization requires a local database")
	}
	source, id, err := RevisionRef(session)
	if err != nil {
		return err
	}
	for _, cfgReader := range cfg.S3Readers {
		if cfgReader.Name != session.Machine {
			continue
		}
		store, binding, err := Open(ctx, cfgReader)
		if err != nil {
			return err
		}
		store.UseCatalogCache(cfg.DataDir)
		r := reader{cfg: cfg, name: cfgReader.Name, binding: binding, database: database, store: store}
		return r.visitRevision(ctx, session.ID, source, id, visit)
	}
	return errors.New("S3 archive reader is no longer configured")
}

func (r *reader) visitRevision(ctx context.Context, sessionID, source, id string, visit func(rawsync.CanonicalManifest, *rawderive.Materialization) error) error {
	check := func() error {
		return r.database.CheckS3Session(ctx, r.name, r.binding, source, sessionID, id)
	}
	if err := check(); err != nil {
		return err
	}
	revisions, err := r.store.Catalog(ctx)
	if err != nil {
		return err
	}
	for _, rev := range revisions {
		if rev.ID != id || raws3.SourceID(rev.Manifest) != source {
			continue
		}
		if err := CheckIsolation(ctx, r.cfg, scratchDir(r.cfg)); err != nil {
			return err
		}
		return withFiles(ctx, r.cfg, r.store, rev, func(m rawsync.CanonicalManifest, tree *rawderive.Materialization) error {
			// A local refresh or prune can invalidate the selection during the download.
			if err := check(); err != nil {
				return err
			}
			return visit(m, tree)
		})
	}
	return errors.New("indexed S3 revision unavailable")
}
