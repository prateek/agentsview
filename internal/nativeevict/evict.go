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
	CheckRemovalMode(context.Context) error
	RestoreCurrent(context.Context, string, raws3.Revision) (raws3.Report, error)
}

type verification struct {
	primary, replica currentReader
	protect          func(context.Context, raws3.Revision) error
	unavailable      string
}

// Run verifies recovery from the primary archive and a separate replica.
// Apply requires exclusive access to the writer checkpoint and an initialized journal.
func Run(ctx context.Context, store, replica *raws3.Store, protection Protection, journal Journal,
	policy raws3.Retention, manifest string, candidates []Candidate, scan func(context.Context, string) ([]Candidate, error),
) ([]raws3.CacheResult, error) {
	if store == nil {
		return nil, errors.New("primary verification required for native removal")
	}
	v := verification{primary: store, replica: replica, protect: func(ctx context.Context, rev raws3.Revision) error {
		return protection.Check(ctx, replica, rev)
	}}
	if err := store.CheckReplica(ctx, replica); err != nil {
		if policy.Apply || ctx.Err() != nil {
			return nil, err
		}
		v.unavailable = err.Error()
	}
	return v.run(ctx, journal, policy, manifest, candidates, scan)
}

func (v verification) run(ctx context.Context, journal Journal,
	policy raws3.Retention, manifest string, candidates []Candidate, scan func(context.Context, string) ([]Candidate, error),
) ([]raws3.CacheResult, error) {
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
		row.Bytes = c.Revision.Manifest.Entries[0].Length
		// Avoid recovering recent or obviously changed sources. The detached
		// descriptor is checked independently before any removal.
		info, err := os.Lstat(c.Path)
		if err != nil || !info.Mode().IsRegular() || info.Size() != row.Bytes || !info.ModTime().Before(before) {
			row.Reason = "recent or changed source"
			results = append(results, row)
			continue
		}
		if v.unavailable != "" {
			row.Reason = v.unavailable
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
		digest, err := v.recoverBoth(ctx, c.Revision)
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
			return v.protect(ctx, c.Revision)
		}
		if !slices.ContainsFunc(current, func(now Candidate) bool {
			return now.Reason == "" && now.Path == c.Path && now.Revision.ID == c.Revision.ID
		}) {
			row.Reason = "source or dependency changed during verification"
		} else if err := recheck(ctx); err != nil {
			row.Reason = err.Error()
			return append(results, row), err
		} else if err := journal.apply(ctx, c, digest, before, &row, recheck); err != nil {
			return append(results, row), err
		}
		results = append(results, row)
	}
	return results, errors.Join(ctx.Err(), incomplete, limited)
}

func (v verification) recoverBoth(ctx context.Context, rev raws3.Revision) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if err := v.protect(ctx, rev); err != nil {
		return zero, err
	}
	digest, err := nativeRecoveryDigest(ctx, v.primary, rev)
	if err != nil {
		return zero, errors.New("independent recovery failed")
	}
	second, err := nativeRecoveryDigest(ctx, v.replica, rev)
	if err != nil {
		return zero, errors.New("replica recovery failed")
	}
	if second != digest {
		return zero, errors.New("replica recovery bytes differ")
	}
	if err := v.primary.CheckRemovalMode(ctx); err != nil {
		return zero, errors.New("cannot verify primary archive marker")
	}
	if err := v.replica.CheckRemovalMode(ctx); err != nil {
		return zero, errors.New("cannot verify replica archive marker")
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
