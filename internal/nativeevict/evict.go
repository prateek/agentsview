// Package nativeevict verifies recovery and stages removal of local originals.
package nativeevict

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/raws3"
)

// Each apply attempt can require a fresh discovery of every provider root.
// Count failed attempts too, so a busy or unavailable archive cannot defeat
// the bound. A preview performs one discovery regardless of its size.
const maxApplyAttempts = 32

type currentReader interface {
	CheckRemoval(context.Context, raws3.Revision) error
	RestoreCurrent(context.Context, string, raws3.Revision) (raws3.Report, error)
}

// Run verifies recovery from the encrypted archive. Apply requires exclusive
// access to the writer checkpoint and an initialized journal.
func Run(ctx context.Context, store *raws3.Store, journal Journal,
	policy raws3.Retention, manifest string, candidates []Candidate, scan func(context.Context, string) ([]Candidate, error),
) ([]raws3.CacheResult, error) {
	if store == nil {
		return nil, errors.New("an archive reader is required for native removal")
	}
	return run(ctx, store, journal, policy, manifest, candidates, scan)
}

func run(ctx context.Context, store currentReader, journal Journal,
	policy raws3.Retention, manifest string, candidates []Candidate, scan func(context.Context, string) ([]Candidate, error),
) ([]raws3.CacheResult, error) {
	if policy.OlderThan <= 0 || policy.Apply && (journal == "" || scan == nil) {
		return nil, errors.New("native removal requires a positive age and apply requires a journal and source scan")
	}
	requested := slices.Clone(policy.Keep)
	if manifest != "" {
		requested = append(requested, manifest)
	}
	for _, id := range requested {
		if id == "" || !slices.ContainsFunc(candidates, func(c Candidate) bool { return c.Revision.ID == id }) {
			return nil, errors.New("requested manifest must match a current local source")
		}
	}
	before := time.Now().Add(-policy.OlderThan)
	results := []raws3.CacheResult{}
	var incomplete, limited error
	attempts := 0
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		if manifest != "" && c.Revision.ID != manifest {
			continue
		}
		row := raws3.CacheResult{ManifestID: c.Revision.ID, Action: "deferred", Reason: c.Reason}
		if slices.Contains(policy.Keep, c.Revision.ID) {
			row.Action = "kept"
			row.Reason = "retention policy"
		}
		if row.Reason != "" {
			results = append(results, row)
			continue
		}
		if len(c.Revision.Manifest.Entries) != 1 {
			return results, errors.New("expected a single native transcript")
		}
		row.Bytes = c.Revision.Manifest.Entries[0].Length
		// Avoid recovering recent or obviously changed sources. The detached
		// descriptor is checked independently before any removal.
		if !nativeCandidateReady(c.Path, row.Bytes, before) {
			row.Reason = "recent or changed source"
			results = append(results, row)
			continue
		}
		if policy.Apply {
			if attempts == maxApplyAttempts {
				row.Reason = "batch limit reached"
				results = append(results, row)
				if limited == nil {
					limited = fmt.Errorf("native apply limited to %d recovery attempts, repeat the command or use --manifest to select a deferred revision", maxApplyAttempts)
				}
				continue
			}
			attempts++
		}
		digest, err := verifyRecovery(ctx, store, c.Revision)
		if err == nil && !policy.Apply {
			// Apply does this after the dependency scan, just before staging.
			err = store.CheckRemoval(ctx, c.Revision)
		}
		if err != nil {
			row.Reason = err.Error()
			incomplete = errors.New("one or more native sources failed recovery")
			results = append(results, row)
			continue
		}
		if !policy.Apply {
			row.Action, err = detachNative(ctx, c.Path, "", digest, before, nil)
			if err != nil {
				row.Reason = err.Error()
			}
			results = append(results, row)
			continue
		}
		// A new conversation can introduce a dependency while a recovery
		// is in progress. Re-evaluate before each move.
		current, err := scan(ctx, c.Path)
		if err != nil {
			return results, err
		}
		recheck := func(ctx context.Context) error {
			// Bound the wait for storage while the transcript is staged.
			checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return store.CheckRemoval(checkCtx, c.Revision)
		}
		if !slices.ContainsFunc(current, func(now Candidate) bool {
			return now.Reason == "" && now.Path == c.Path && now.Revision.ID == c.Revision.ID
		}) {
			row.Reason = "source or dependency changed during verification"
		} else if err := recheck(ctx); err != nil {
			// Check again after discovery. Even a rolled-back move resets
			// the file's age if storage became unavailable during the scan.
			row.Reason = err.Error()
			return append(results, row), err
		} else if err := journal.apply(ctx, c, digest, before, &row, recheck); err != nil {
			return append(results, row), err
		}
		results = append(results, row)
	}
	return results, errors.Join(ctx.Err(), incomplete, limited)
}

func verifyRecovery(ctx context.Context, store currentReader, rev raws3.Revision) ([sha256.Size]byte, error) {
	if err := store.CheckRemoval(ctx, rev); err != nil {
		return [sha256.Size]byte{}, err
	}
	digest, err := nativeRecoveryDigest(ctx, store, rev)
	if err != nil {
		// Restore errors may contain local paths or storage details.
		return [sha256.Size]byte{}, errors.Join(ctx.Err(), errors.New("archive recovery failed"))
	}
	return digest, nil
}

// Recover from the reader's catalog into fresh private storage. The digest
// covers the reconstructed file, which can span many archive objects.
func nativeRecoveryDigest(ctx context.Context, store currentReader, rev raws3.Revision) (digest [32]byte, resultErr error) {
	base, err := os.MkdirTemp("", "agentsview-recovery-*")
	if err != nil {
		return digest, err
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(base)) }()
	dest := filepath.Join(base, "tree")
	report, err := store.RestoreCurrent(ctx, dest, rev)
	if err != nil {
		return digest, err
	}
	m := rev.Manifest
	if !report.Verified || report.Files != 1 || !slices.Equal(report.Selections, []string{rev.ID}) || len(m.Entries) != 1 {
		return digest, errors.New("expected one verified native transcript")
	}
	entry := m.Entries[0]
	path := filepath.Join(dest, string(m.Provider), m.ConfiguredRootID, filepath.FromSlash(entry.Path))
	f, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	h := sha256.New()
	n, err := io.Copy(h, ctxio.Reader{Context: ctx, Reader: f})
	if err = errors.Join(err, f.Close()); err != nil {
		return digest, err
	}
	if n != entry.Length {
		return digest, io.ErrUnexpectedEOF
	}
	return [32]byte(h.Sum(nil)), nil
}
