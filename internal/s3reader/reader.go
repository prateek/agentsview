package s3reader

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/archivesource"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	syncer "go.kenn.io/agentsview/internal/sync"
)

// Report counts source generations, which can each supply multiple sessions.
type Report struct {
	Machine   string `json:"machine"`
	Sources   int    `json:"sources"`
	Indexed   int    `json:"indexed"`
	Unchanged int    `json:"unchanged"`
	Failed    int    `json:"failed"`
}

type catalog interface {
	rawderive.ObjectStore
	Catalog(context.Context) ([]raws3.Revision, error)
	Identity() rawsync.AuthIdentity
}

type reader struct {
	cfg           config.Config
	name, binding string
	store         catalog
	database      *db.DB
	engine        *syncer.Engine
}

// Refresh follows only complete heads of a validated catalog. With no
// engine, the one-shot caller must own the local archive's writer lock.
func Refresh(ctx context.Context, cfg config.Config, source config.S3Reader, database *db.DB, engine *syncer.Engine) (Report, error) {
	return refreshWithin(ctx, cfg, source, database, engine, 10*time.Minute)
}

// A stalled endpoint cannot hold the archive lock or starve other
// subscriptions indefinitely. Completed sources resume from SQLite.
func refreshWithin(ctx context.Context, cfg config.Config, source config.S3Reader, database *db.DB, engine *syncer.Engine, limit time.Duration) (Report, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	store, binding, err := Open(ctx, source)
	if err != nil {
		return Report{Machine: source.Name}, err
	}
	r := reader{cfg: cfg, name: source.Name, binding: binding, store: store, database: database, engine: engine}
	return r.refresh(ctx)
}

func (r reader) exclusive(ctx context.Context, fn func() error) error {
	if r.engine == nil {
		return fn()
	}
	return r.engine.RunExclusiveCtx(ctx, fn)
}

func (r reader) refresh(ctx context.Context) (Report, error) {
	report := Report{Machine: r.name}
	if err := CheckIsolation(r.cfg, scratchDir(r.cfg)); err != nil {
		return report, err
	}
	revisions, err := r.store.Catalog(ctx)
	if err != nil {
		return report, fmt.Errorf("verifying archive catalog: %w", err)
	}
	heads := make(map[string]db.S3Head)
	history := make(map[string]db.S3Position, len(revisions))
	for _, rev := range revisions {
		key := raws3.SourceID(rev.Manifest)
		history[rev.ID] = db.S3Position{Source: key, Generation: rev.Generation}
		if rev.Latest {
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
		return report, err
	}

	var firstErr error
	for _, rev := range revisions {
		if err = ctx.Err(); err != nil {
			return report, err
		}
		if !rev.Latest {
			continue
		}
		key := raws3.SourceID(rev.Manifest)
		old, ok := states[key]
		if !ok || old.Observed != heads[key] {
			return report, errors.New("S3 observation does not match catalog")
		}
		target, targetErr := archivesource.CompletionTarget(string(rev.Manifest.Provider), rev.ID, r.cfg)
		if targetErr == nil && old.Indexed == rev.ID && old.Target == target {
			report.Unchanged++
			continue
		}
		if targetErr == nil {
			targetErr = r.index(ctx, rev, key, old, target)
		}
		if targetErr != nil {
			report.Failed++
			if firstErr == nil {
				firstErr = fmt.Errorf("revision %s: %w", rev.ID, targetErr)
			}
			continue
		}
		report.Indexed++
	}
	return report, firstErr
}

func (r reader) index(ctx context.Context, rev raws3.Revision, source string, old db.S3State, target string) error {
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
	// The database also checks the expected owner and revision in the write.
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

var revisionID = regexp.MustCompile(`^[0-9a-f]{64}$`)

// RevisionRef reads the exact archive reference stored with an indexed row.
func RevisionRef(session *db.Session) (source, id string, err error) {
	if session == nil || session.FilePath == nil {
		return "", "", errors.New("S3 materialization requires an indexed session")
	}
	ref, ok := strings.CutPrefix(*session.FilePath, "s3-archive://"+session.Machine+"/")
	source, id, found := strings.Cut(ref, "/")
	if !ok || !found || !revisionID.MatchString(source) || !revisionID.MatchString(id) {
		return "", "", errors.New("invalid S3 session reference")
	}
	return source, id, nil
}

// WithRevision selects the source recorded with the local search result.
// A later remote head never changes which native files this call installs.
func WithRevision(ctx context.Context, cfg config.Config, database *db.DB, session *db.Session, visit func(rawsync.CanonicalManifest, *rawderive.Materialization) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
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
		if err = database.CheckS3Session(ctx, cfgReader.Name, binding, source, session.ID, id); err != nil {
			return err
		}
		revisions, err := store.Catalog(ctx)
		if err != nil {
			return err
		}
		for _, rev := range revisions {
			if rev.ID == id && raws3.SourceID(rev.Manifest) == source {
				if err = CheckIsolation(cfg, scratchDir(cfg)); err != nil {
					return err
				}
				return withFiles(ctx, cfg, store, rev, func(m rawsync.CanonicalManifest, tree *rawderive.Materialization) error {
					if err := database.CheckS3Session(ctx, cfgReader.Name, binding, source, session.ID, id); err != nil {
						return err
					}
					return visit(m, tree)
				})
			}
		}
		return errors.New("indexed S3 revision unavailable")
	}
	return errors.New("S3 archive reader is no longer configured")
}
