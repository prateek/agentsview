package nativeevict

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

// The writer checkpoint excludes concurrent removers. There can be at
// most one in-flight rename. Its original name exists only in this private
// intent. Permanent receipts identify the exact revision without local paths.
type (
	Journal      string
	removalCheck func(context.Context) error
	nativeIntent struct {
		ID     string   `json:"manifest_id"`
		Path   string   `json:"path"`
		Digest [32]byte `json:"sha256"`
	}
)

var (
	errProtectionChanged = errors.New("protection changed during local staging")
	errNativeStaged      = errors.New("native staging requires recovery")
	errNativePending     = errors.New("interrupted native eviction, use s3-evict-native --recover and inspect s3-native-eviction in the data directory")
)

func (j Journal) path(name string) string { return filepath.Join(string(j), name) }
func (j Journal) Prepare(ctx context.Context, recoverOnly bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(string(j), 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := safefileio.ValidatePrivateDir(string(j)); err != nil {
		return err
	}
	if err := atomicfile.SyncDir(filepath.Dir(string(j))); err != nil {
		return err
	}
	f, err := safefileio.OpenCurrentUserFile(j.path("intent.json"))
	if errors.Is(err, os.ErrNotExist) {
		return j.empty()
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if !recoverOnly {
		return errNativePending
	}
	var intent nativeIntent
	if err := json.UnmarshalRead(io.LimitReader(f, 16<<10), &intent); err != nil || !filepath.IsAbs(intent.Path) ||
		filepath.Clean(intent.Path) != intent.Path || filepath.Ext(intent.Path) != ".jsonl" || !validNativeID(intent.ID) {
		return errNativePending
	}
	// Recovery is local and conservative. It can restore a detached file
	// or reconcile an already finished move. It never completes a deletion.
	staged := j.path("original")
	info, err := os.Lstat(staged)
	if err == nil {
		if !info.Mode().IsRegular() {
			return errNativePending
		}
		probe := staged + ".probe"
		other, probeErr := os.Lstat(probe)
		if probeErr == nil {
			if !os.SameFile(info, other) || !other.Mode().IsRegular() || !redundantNativeProbe(staged) {
				return errNativePending
			}
			if err := os.Remove(probe); err != nil {
				return err
			}
		} else if !errors.Is(probeErr, os.ErrNotExist) {
			return errNativePending
		}
		parent := filepath.Dir(intent.Path)
		resolved, err := filepath.EvalSymlinks(parent)
		if err != nil || resolved != parent {
			return errNativePending
		}
		if err := atomicfile.RenameNoReplace(staged, intent.Path); err != nil {
			return errors.New("cannot restore the staged original without overwriting another file, inspect s3-native-eviction/original")
		}
		if err := atomicfile.SyncDir(parent); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return errNativePending
	}
	// A crash may have followed unlink but preceded the receipt. Preserve
	// that distinction rather than claiming a new verification on restart.
	return j.finish(intent, "reconciled")
}

func validNativeID(id string) bool {
	_, err := rawsync.NewObjectRef(id, 0)
	return err == nil
}

func (j Journal) empty() error {
	for _, name := range []string{"original", "original.probe"} {
		if _, err := os.Lstat(j.path(name)); !errors.Is(err, os.ErrNotExist) {
			return errNativePending
		}
	}
	return nil
}

func (j Journal) finish(intent nativeIntent, action string) error {
	if err := j.empty(); err != nil {
		return err
	}
	if err := atomicfile.SyncDir(string(j)); err != nil {
		return err
	}
	receipt := struct {
		Manifest string    `json:"manifest_id"`
		Digest   [32]byte  `json:"sha256"`
		Action   string    `json:"action"`
		At       time.Time `json:"at"`
	}{intent.ID, intent.Digest, action, time.Now().UTC()}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if err := atomicfile.WriteFile(j.path(intent.ID+".json"), data, atomicfile.WithPrivate()); err != nil {
		return err
	}
	if err := os.Remove(j.path("intent.json")); err != nil {
		return err
	}
	return atomicfile.SyncDir(string(j))
}

func (j Journal) apply(ctx context.Context, c Candidate, digest [32]byte, before time.Time, row *raws3.CacheResult, recheck removalCheck) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	intent := nativeIntent{c.Revision.ID, c.Path, digest}
	if !validNativeID(intent.ID) {
		return errors.New("invalid native restore receipt")
	}
	data, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	if err := atomicfile.WriteNew(j.path("intent.json"), data, atomicfile.WithPrivate()); err != nil {
		return err
	}
	row.Action, err = detachNative(ctx, c.Path, j.path("original"), digest, before, recheck)
	if errors.Is(err, errNativeStaged) {
		// The unlink may already have happened or rollback may have
		// collided with a newly created transcript. Preserve the intent.
		row.Action = "unresolved"
		row.Reason = errNativeStaged.Error()
		return errNativePending
	}
	if err != nil {
		row.Reason = err.Error()
		if errors.Is(err, errProtectionChanged) {
			return errors.Join(err, j.finish(intent, row.Action))
		}
	}
	return j.finish(intent, row.Action)
}
