package raws3

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"go.kenn.io/agentsview/internal/httputil"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/atomicfile"
)

// LocalCache manages private, read-only copies. Only AgentsView writes these
// trees. A provider's working directory can have uncoordinated writers and
// must never be adopted. The cache has no upload or remote deletion methods.
type LocalCache struct {
	Directory   string
	Destination string
	Reader      interface {
		Catalog(context.Context) ([]Revision, error)
		restoreRevisions(context.Context, string, []Revision) (Report, error)
	}
}

type Retention struct {
	OlderThan time.Duration
	Keep      []string
	Apply     bool
}

type CacheResult struct {
	ManifestID string `json:"manifest_id"`
	Action     string `json:"action"`
	Reason     string `json:"reason,omitempty"`
	Bytes      int64  `json:"bytes"`
}

type cacheReceipt struct {
	ManifestID  string                   `json:"manifest_id"`
	InstalledAt time.Time                `json:"installed_at"`
	Files       map[string]cacheIdentity `json:"files"`
}

var cacheID = regexp.MustCompile(`^[0-9a-f]{64}$`)

const (
	cacheMarker     = ".agentsview-raw-cache"
	maxCacheReceipt = 8 << 20
)

// Populate creates a new cache or extends one bound to the same destination.
// Existing copies stay in place until an explicit eviction.
func (c LocalCache) Populate(ctx context.Context, manifest string) ([]CacheResult, error) {
	return c.run(ctx, manifest, nil)
}

// Evict reopens the remote catalog on every invocation. No cached decision or
// local upload receipt authorizes removal, even after an interrupted apply.
func (c LocalCache) Evict(ctx context.Context, manifest string, policy Retention) ([]CacheResult, error) {
	if policy.OlderThan <= 0 {
		return nil, errors.New("--older-than must be positive")
	}
	return c.run(ctx, manifest, &policy)
}

func (c LocalCache) run(ctx context.Context, manifest string, policy *Retention) ([]CacheResult, error) {
	if c.Destination == "" || c.Directory == "" || (manifest != "" && !cacheID.MatchString(manifest)) {
		return nil, errors.New("invalid cache destination, directory or manifest")
	}
	revs, err := c.Reader.Catalog(ctx)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]Revision)
	var ids []string
	for _, rev := range revs {
		if rev.Manifest.Kind != rawsync.ManifestSnapshot {
			continue
		}
		byID[rev.ID] = rev
		if policy == nil && ((manifest == "" && rev.Latest) || manifest == rev.ID) {
			ids = append(ids, rev.ID)
		}
	}
	if policy == nil && len(ids) == 0 {
		return nil, errors.New("no matching S3 snapshots")
	}
	lock, err := c.lock(ctx, policy == nil)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if policy != nil {
		entries, err := os.ReadDir(c.Directory)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if cacheID.MatchString(entry.Name()) {
				ids = append(ids, entry.Name())
			}
		}
		for _, keep := range policy.Keep {
			if !slices.Contains(ids, keep) {
				return nil, errors.New("--keep must name a local manifest")
			}
		}
		if manifest != "" {
			if !slices.Contains(ids, manifest) {
				return nil, errors.New("manifest is not cached")
			}
			ids = []string{manifest}
		}
	}

	var results []CacheResult
	var blocked bool
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		result := CacheResult{ManifestID: id}
		if policy != nil && slices.Contains(policy.Keep, id) {
			result.Action, result.Reason = "keep", "pinned"
		} else if rev, found := byID[id]; !found {
			result.Action, result.Reason = "defer", "missing_manifest"
			if state, err := inspectCacheUnit(ctx, filepath.Join(c.Directory, id)); err == nil && state.exists && !state.receipt {
				result.Action, result.Reason = "absent", ""
			}
		} else {
			c.process(ctx, rev, policy, &result)
		}
		blocked = blocked || result.Action == "defer"
		results = append(results, result)
	}
	if blocked {
		return results, errors.New("one or more S3 cache operations deferred")
	}
	return results, ctx.Err()
}

// The directory descriptor owns the interprocess lock. A preview must never
// create a lock file or initialize an arbitrary existing directory.
func (c LocalCache) lock(ctx context.Context, create bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	marker := filepath.Join(c.Directory, cacheMarker)
	destination, err := httputil.ParseDestination(c.Destination)
	if err != nil {
		return nil, err
	}
	value := cacheBinding(destination.String())
	if create {
		if err := os.Mkdir(c.Directory, 0o700); err == nil {
			if err := atomicfile.WriteNew(marker, []byte(value), atomicfile.WithPrivate()); err != nil {
				return nil, err
			}
		} else if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
	}
	fi, err := os.Lstat(c.Directory)
	if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		return nil, errors.New("expected a private managed cache directory")
	}
	dir, err := os.Open(c.Directory)
	if err != nil {
		return nil, err
	}
	opened, err := dir.Stat()
	if err != nil || !os.SameFile(fi, opened) {
		dir.Close()
		return nil, errors.New("cache directory changed")
	}
	if err := lockCache(dir); err != nil {
		dir.Close()
		return nil, err
	}
	data, err := readCacheFile(ctx, marker, int64(len(value)))
	if err != nil || (string(data) != value && !legacyCacheBinding(string(data), c.Destination, destination)) {
		dir.Close()
		return nil, errors.New("expected an AgentsView cache for this S3 destination")
	}
	if create && string(data) != value {
		if err := atomicfile.WriteFile(marker, []byte(value), atomicfile.WithPrivate()); err != nil {
			dir.Close()
			return nil, err
		}
	}
	return dir, nil
}

func cacheBinding(destination string) string {
	return fmt.Sprintf("agentsview-raw-cache-1\n%x\n", sha256.Sum256([]byte(destination)))
}

// Legacy markers hashed the spelling supplied at creation. Match that
// spelling or its explicit default-port form, preserving the bucket and mode.
func legacyCacheBinding(marker, original string, canonical *url.URL) bool {
	if marker == cacheBinding(original) {
		return true
	}
	if canonical.Port() != "" {
		return false
	}
	explicit := *canonical
	if explicit.Scheme == "https" {
		explicit.Host += ":443"
	} else {
		explicit.Host += ":80"
	}
	return marker == cacheBinding(explicit.String())
}

func readCacheFile(ctx context.Context, path string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("invalid cache metadata")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, limit+1))
}

// Each unit keeps a durable receipt. data is a complete installed generation,
// retiring is an interrupted eviction, and neither means the copy is absent.
// The same exclusive lock covers install, verification, staging and unlink.
func (c LocalCache) process(ctx context.Context, rev Revision, policy *Retention, result *CacheResult) {
	unit := filepath.Join(c.Directory, rev.ID)
	live := filepath.Join(unit, "data")
	stage := filepath.Join(unit, "retiring")
	receipt := filepath.Join(unit, "receipt.json")
	result.Action, result.Reason = "defer", "invalid_local_state"
	state, err := inspectCacheUnit(ctx, unit)
	if err != nil {
		return
	}
	layout := layoutFor(rev.Manifest)
	var record cacheReceipt
	if state.receipt {
		body, err := readCacheFile(ctx, receipt, maxCacheReceipt)
		if err != nil || json.Unmarshal(body, &record) != nil || record.ManifestID != rev.ID ||
			record.InstalledAt.IsZero() || len(record.Files) != len(layout.files) {
			return
		}
		for name := range layout.files {
			if _, ok := record.Files[name]; !ok {
				return
			}
		}
	}
	if policy == nil {
		if state.retiring {
			result.Reason = "interrupted_eviction"
			return
		}
		if state.installed {
			local, err := layout.inspect(ctx, live, false)
			if err != nil || !local.matches(record, false) {
				result.Reason = "local_changed"
				return
			}
			result.Action, result.Reason, result.Bytes = "keep", "already_installed", local.bytes
			return
		}
	} else {
		if !state.installed && !state.retiring {
			result.Action, result.Reason = "absent", ""
			return
		}
		if time.Since(record.InstalledAt) < policy.OlderThan {
			result.Action, result.Reason = "keep", "recent"
			return
		}
	}

	// This scratch tree is never an input to a later run. A fresh restoration
	// covers the whole revision, including every companion, before any move.
	// Installation publishes by same-volume rename. Verification can use a
	// separate temporary volume and leaves even the cache directory unchanged.
	var parent string
	if policy == nil {
		parent = c.Directory
	}
	tmp, err := os.MkdirTemp(parent, ".agentsview-cache-")
	if err != nil {
		return
	}
	defer func() {
		if err := os.RemoveAll(tmp); err != nil {
			result.Action, result.Reason = "defer", "cleanup_failed"
		}
	}()
	fresh := filepath.Join(tmp, "data")
	report, err := c.Reader.restoreRevisions(ctx, fresh, []Revision{rev})
	if err != nil || !report.Verified || report.Tombstones != 0 || report.Files == 0 ||
		report.Files != len(rev.Manifest.Entries) || !slices.Equal(report.Selections, []string{rev.ID}) {
		result.Reason = "restore_failed"
		return
	}
	proof, err := layout.inspect(ctx, fresh, true)
	if err != nil || len(proof.files) != report.Files {
		result.Reason = "restore_failed"
		return
	}
	if policy == nil {
		record = cacheReceipt{ManifestID: rev.ID, InstalledAt: time.Now().UTC(), Files: proof.files}
		if err := record.install(ctx, tmp, unit, state.exists); err != nil {
			result.Reason = "install_failed"
			return
		}
		result.Action, result.Reason, result.Bytes = "cached", "", proof.bytes
		return
	}
	path := live
	if state.retiring {
		path = stage
	}
	local, err := layout.inspect(ctx, path, false)
	if err != nil || !local.matches(record, state.retiring) {
		result.Reason = "local_changed"
		return
	}
	result.Bytes = local.bytes
	if !policy.Apply {
		result.Action, result.Reason = "eligible", ""
		return
	}
	if !state.retiring {
		if ctx.Err() != nil || atomicfile.RenameNoReplace(live, stage) != nil {
			result.Reason = "staging_failed"
			return
		}
	}
	// Make the intent durable even when a previous invocation was interrupted
	// between the exclusive rename and the directory sync.
	if err := atomicfile.SyncDir(unit); err != nil {
		result.Reason = "staging_failed"
		return
	}
	staged, err := layout.inspect(ctx, stage, false)
	if err != nil || !maps.Equal(staged.files, local.files) || !slices.Equal(staged.dirs, local.dirs) {
		result.Reason = "staged_copy_changed"
		return
	}
	if err := staged.remove(ctx, stage); err != nil {
		result.Reason = "interrupted_eviction"
		return
	}
	result.Action, result.Reason = "evicted", ""
}

type cacheUnit struct {
	exists, receipt, installed, retiring bool
}

// Older builds could leave a completely empty unit after a failed download.
// Any other existing unit must have a receipt and only recognized members.
func inspectCacheUnit(ctx context.Context, unit string) (cacheUnit, error) {
	var state cacheUnit
	if err := ctx.Err(); err != nil {
		return state, err
	}
	dir, err := os.Lstat(unit)
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err != nil || !dir.IsDir() || dir.Mode().Perm() != 0o700 {
		return state, errors.New("expected a private cache unit")
	}
	state.exists = true
	members, err := os.ReadDir(unit)
	if err != nil {
		return state, err
	}
	for _, member := range members {
		switch {
		case member.Name() == "receipt.json" && member.Type().IsRegular():
			state.receipt = true
		case member.Name() == "data" && member.IsDir():
			state.installed = true
		case member.Name() == "retiring" && member.IsDir():
			state.retiring = true
		default:
			return state, errors.New("unknown cache unit member")
		}
	}
	if len(members) > 0 && !state.receipt || state.installed && state.retiring {
		return state, errors.New("incomplete cache unit")
	}
	return state, nil
}

func (r cacheReceipt) install(ctx context.Context, tmp, unit string, exists bool) error {
	data, err := json.Marshal(r)
	if err != nil || len(data) > maxCacheReceipt {
		return errors.New("invalid cache receipt")
	}
	// Publish a new unit as one directory. When restoring an evicted unit,
	// retain its directory and publish the replacement receipt before data.
	src, dest, parent := tmp, unit, tmp
	if exists {
		src, dest, parent = filepath.Join(tmp, "data"), filepath.Join(unit, "data"), unit
	}
	if err := atomicfile.WriteFile(filepath.Join(parent, "receipt.json"), data, atomicfile.WithPrivate()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := atomicfile.RenameNoReplace(src, dest); err != nil {
		return err
	}
	return atomicfile.SyncDir(filepath.Dir(dest))
}
