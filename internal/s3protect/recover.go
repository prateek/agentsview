package s3protect

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

type Recovery struct {
	RecordDir, PolicyPath, Key, Destination string
	Manifest, Snapshot                      string
	Reader                                  Access
	Insecure                                bool
	MaxBytes                                int64
}

// Recover needs no live primary or verifier. A newer version or a delete
// marker may hide every recorded key, so never list or read latest here.
func Recover(ctx context.Context, o Recovery) (report raws3.Report, err error) {
	if o.Destination == "" || o.RecordDir == "" || o.PolicyPath == "" || o.Key == "" || o.MaxBytes <= 0 ||
		o.Manifest != "" && o.Snapshot != "" {
		return report, errors.New("provide a record, policy, recovery key, fresh destination and at most one selection")
	}
	if _, err := os.Lstat(o.Destination); !errors.Is(err, os.ErrNotExist) {
		return report, errors.New("recovery requires a new destination")
	}
	policy, _, err := LoadPolicy(ctx, o.PolicyPath)
	if err != nil {
		return report, err
	}
	rec, err := readRecord(ctx, o.RecordDir, policy)
	if err != nil {
		return report, err
	}
	replica, err := o.Reader.open(rec.Bucket, rec.Endpoint, o.Insecure)
	if err != nil {
		return report, err
	}
	work, err := os.MkdirTemp("", "agentsview-pinned-*")
	if err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(work)) }()
	if err := safefileio.EnsurePrivateDirShallow(work); err != nil {
		return report, err
	}
	dir := filepath.Join(work, "archive")
	if err := safefileio.EnsurePrivateDirShallow(dir); err != nil {
		return report, err
	}
	sizes := make(map[string]int64, len(rec.Objects))
	var metadata []string
	for name, obj := range rec.Objects {
		sizes[name] = obj.Size
		if name == s3layout.ModeKey || strings.HasPrefix(name, raws3.EncryptedPrefix+"/commits/") || name == raws3.EncryptedPrefix+"/snapshots/"+o.Snapshot {
			metadata = append(metadata, name)
		}
	}
	budget, err := rec.download(ctx, replica, dir, metadata, o.MaxBytes)
	if err != nil {
		return report, err
	}
	cp := filepath.Join(work, checkpointName)
	if err := atomicfile.WriteNew(cp, rec.checkpoint, atomicfile.WithPrivate()); err != nil {
		return report, err
	}
	store, err := raws3.OpenFrozenReader(ctx, rec.Bucket, o.Key, cp, dir, sizes)
	if err != nil {
		return report, errors.New("cannot open recovered encrypted archive, check the reader key")
	}
	keys, err := store.RecoveryKeys(ctx, o.Manifest, o.Snapshot)
	if err != nil {
		return report, err
	}
	if _, err := rec.download(ctx, replica, dir, keys, budget); err != nil {
		return report, err
	}
	if o.Snapshot != "" {
		return store.RestoreSnapshot(ctx, o.Destination, o.Snapshot)
	}
	return store.Restore(ctx, o.Destination, o.Manifest)
}

type versionReader interface {
	fetchRecovery(context.Context, string, slot, string) error
}

func (r record) download(ctx context.Context, replica versionReader, dir string, keys []string, limit int64) (int64, error) {
	for _, k := range keys {
		obj, ok := r.Objects[k]
		if !ok || !validKey(k) {
			return 0, errors.New("selection not covered by signed inventory")
		}
		if obj.Size > limit {
			return 0, errors.New("record exceeds recovery staging budget")
		}
		limit -= obj.Size
	}
	for _, k := range keys {
		obj := r.Objects[k]
		file := objectPath(dir, k)
		if err := replica.fetchRecovery(ctx, k, slot{Version: obj.Version, Size: obj.Size}, file); err != nil {
			return 0, fmt.Errorf("read protected replica version: %w", err)
		}
		digest, err := digestFile(ctx, file, obj.Size)
		if err != nil || digest != obj.Digest {
			return 0, errors.New("pinned replica bytes differ from signed inventory")
		}
	}
	return limit, nil
}
