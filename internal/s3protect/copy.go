package s3protect

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

type Access struct {
	Endpoint, Region, ID, Secret, Token string
}

func (a Access) open(bucket, expected string, insecure bool) (*remote, error) {
	name, err := endpoint(a.Endpoint, insecure)
	if err != nil || name != expected {
		return nil, errors.New("S3 endpoint differs from enrollment")
	}
	if a.ID == "" || a.Secret == "" || a.Region == "" {
		return nil, errors.New("S3 access key, secret and region required")
	}
	return newRemote(name, a.Region, bucket, a.ID, a.Secret, a.Token), nil
}

type Options struct {
	Dir, Checkpoint, Key    string
	Primary, Reader, Writer Access
	Insecure                bool
	MaxBytes                int64
}

type reader interface {
	list(context.Context, bool) (map[string]slot, error)
	fetch(context.Context, string, slot, string) (time.Time, error)
}
type creator interface {
	create(context.Context, string, string, int64) error
}

type job struct {
	archive
	source, target reader
	writer         creator
	policy         Policy
	opts           Options
	stage          string
}

func newJob(ctx context.Context, o Options, p Policy) (job, error) {
	var j job
	a, err := settings(ctx, o.Dir)
	if err != nil {
		return j, err
	}
	expected, err := bind(a.Bucket, o.Primary.Endpoint, o.Reader.Endpoint, o.Insecure)
	if err != nil || a != expected {
		return j, errors.New("endpoints do not match enrolled archive")
	}
	if o.Primary.ID == o.Reader.ID || o.Primary.ID == o.Writer.ID || o.Reader.ID == o.Writer.ID {
		return j, errors.New("use three distinct accounts for primary read, replica read and replica create")
	}
	if o.Key == "" || o.Checkpoint == "" || o.MaxBytes <= 0 {
		return j, errors.New("reader key, current signed checkpoint and positive size limit required")
	}
	j = job{archive: a, policy: p, opts: o, stage: filepath.Join(o.Dir, "stage")}
	if j.source, err = o.Primary.open(a.Bucket, a.Primary, o.Insecure); err != nil {
		return j, fmt.Errorf("primary reader: %w", err)
	}
	if j.target, err = o.Reader.open(a.Bucket, a.Replica, o.Insecure); err != nil {
		return j, fmt.Errorf("replica reader: %w", err)
	}
	if j.writer, err = o.Writer.open(a.Bucket, a.Replica, o.Insecure); err != nil {
		return j, fmt.Errorf("replica publisher: %w", err)
	}
	return j, nil
}

func digestFile(ctx context.Context, path string, size int64) (string, error) {
	f, err := safefileio.OpenCurrentUserFile(path)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(ctxio.Reader{Context: ctx, Reader: f}, size+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	if n != size {
		return "", errors.New("staged object has changed size")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func objectPath(root, key string) string { return filepath.Join(root, filepath.FromSlash(key)) }

func checkCapacity(items map[string]slot, limit int64) error {
	if len(items) > maxKeys || items[s3layout.ModeKey].Size == 0 {
		return errors.New("missing root marker or excessive object count")
	}
	for key, v := range items {
		if !validKey(key) || v.Size < 1 || v.Size > maxWireBytes || limit < v.Size {
			return errors.New("invalid object or archive exceeds staging budget")
		}
		limit -= v.Size
	}
	return nil
}

func verifyFrozen(ctx context.Context, bucket, key, work, dir string, sizes map[string]int64, policy Policy) (raws3.Coverage, error) {
	store, err := raws3.OpenFrozenReader(ctx, bucket, key, filepath.Join(work, checkpointName), dir, sizes)
	if err != nil {
		return raws3.Coverage{}, errors.New("cannot open encrypted inventory, check reader key and mode marker")
	}
	coverage, err := store.VerifyProtection(ctx, work, policy.PublicKey)
	if err != nil {
		return raws3.Coverage{}, errors.Join(ctx.Err(), errors.New("signed heads, history, payload or snapshot verification failed"))
	}
	return coverage, nil
}

// Authenticate the source before committing any irreversible replica writes.
// Only reachable keys are published. An abandoned upload cannot claim a slot.
func (j job) freeze(ctx context.Context, cp []byte, from map[string]slot) (raws3.Coverage, error) {
	var empty raws3.Coverage
	if err := checkCapacity(from, j.opts.MaxBytes); err != nil {
		return empty, err
	}
	if err := atomicfile.WriteNew(filepath.Join(j.stage, checkpointName), cp, atomicfile.WithPrivate()); err != nil {
		return empty, err
	}
	dir := filepath.Join(j.stage, "source")
	sizes := make(map[string]int64, len(from))
	for k, item := range from {
		if _, err := j.source.fetch(ctx, k, item, objectPath(dir, k)); err != nil {
			return empty, fmt.Errorf("primary: %w", err)
		}
		sizes[k] = item.Size
	}
	return verifyFrozen(ctx, j.Bucket, j.opts.Key, j.stage, dir, sizes, j.policy)
}

func publishRank(key string) int {
	switch {
	case key == s3layout.ModeKey:
		return 0
	case strings.HasPrefix(key, raws3.EncryptedPrefix+"/objects/"):
		return 1
	case strings.HasPrefix(key, raws3.EncryptedPrefix+"/commits/"):
		return 2
	default:
		return 3
	}
}

func planCopy(ctx context.Context, sourceDir string, keys []string, from, to map[string]slot, prior map[string]pin) (map[string]pin, []string, error) {
	objects := make(map[string]pin, len(keys))
	var missing []string
	for _, k := range keys {
		size := from[k].Size
		digest, err := digestFile(ctx, objectPath(sourceDir, k), size)
		if err != nil {
			return nil, nil, err
		}
		objects[k] = pin{Size: size, Digest: digest}
		if _, ok := to[k]; !ok {
			missing = append(missing, k)
		}
	}
	for k, old := range prior {
		if old.Version != to[k].Version || old.Size != objects[k].Size || old.Digest != objects[k].Digest {
			return nil, nil, errors.New("previously protected key missing or changed")
		}
	}
	for k, r := range to {
		if objects[k].Size != r.Size {
			return nil, nil, errors.New("unexpected replica key or changed primary size")
		}
	}
	// The authenticated keys are sorted lexically, preserving generation order.
	slices.SortStableFunc(missing, func(a, b string) int { return publishRank(a) - publishRank(b) })
	return objects, missing, nil
}

func (j job) readBack(ctx context.Context, objects map[string]pin, versions map[string]slot, prior map[string]pin) error {
	for k, v := range versions {
		want := objects[k]
		path := objectPath(filepath.Join(j.stage, "replica"), k)
		until, err := j.target.fetch(ctx, k, v, path)
		if err != nil {
			return fmt.Errorf("replica: %w", err)
		}
		now := time.Now()
		if !until.After(now.Add(receiptLifetime)) {
			return errors.New("replica lock does not cover receipt lifetime")
		}
		if err := j.policy.checkDeadline(until.Unix(), now); err != nil {
			return err
		}
		if until.Before(prior[k].Until) {
			return errors.New("replica retention decreased")
		}
		digest, err := digestFile(ctx, path, want.Size)
		if err != nil || want.Digest != digest {
			return errors.New("replica bytes differ from authenticated source")
		}
		want.Version = v.Version
		want.Until = until
		objects[k] = want
	}
	return nil
}

func (j job) replicate(ctx context.Context, c raws3.Coverage, from map[string]slot, prior map[string]pin, res *Result) (record, map[string]slot, error) {
	var rec record
	to, err := j.target.list(ctx, true)
	if err != nil {
		return rec, nil, fmt.Errorf("list protected replica: %w", err)
	}
	dir := filepath.Join(j.stage, "source")
	objects, missing, err := planCopy(ctx, dir, c.Keys, from, to, prior)
	if err != nil {
		return rec, nil, err
	}
	// A conflicting existing slot must stop the job before publishing new heads.
	if err := j.readBack(ctx, objects, to, prior); err != nil {
		return rec, nil, err
	}
	// Check the first version on an empty target before sending a single
	// payload. An unlocked bucket can otherwise accept a whole backup.
	if len(to) == 0 {
		if len(missing) == 0 || missing[0] != s3layout.ModeKey {
			return rec, nil, errors.New("missing root mode marker")
		}
		if err := j.writer.create(ctx, s3layout.ModeKey, objectPath(dir, s3layout.ModeKey), from[s3layout.ModeKey].Size); err != nil {
			return rec, nil, fmt.Errorf("replica marker: %w", err)
		}
		res.Uploaded++
		to, err = j.target.list(ctx, true)
		if err != nil {
			return rec, nil, err
		}
		if len(to) != 1 || to[s3layout.ModeKey].Size != from[s3layout.ModeKey].Size {
			return rec, nil, errors.New("unexpected first publication")
		}
		if err := j.readBack(ctx, objects, to, prior); err != nil {
			return rec, nil, err
		}
		missing = missing[1:]
	} else if _, found := to[s3layout.ModeKey]; !found {
		return rec, nil, errors.New("refusing to adopt a replica without its original mode marker")
	}
	for _, k := range missing {
		if err := j.writer.create(ctx, k, objectPath(dir, k), from[k].Size); err != nil {
			return rec, nil, fmt.Errorf("replica: %w", err)
		}
		res.Uploaded++
	}
	versions, err := j.target.list(ctx, true)
	if err != nil {
		return rec, nil, fmt.Errorf("list after publication: %w", err)
	}
	if len(versions) != len(objects) {
		return rec, nil, errors.New("incomplete replica publication")
	}
	for k, v := range to {
		if versions[k] != v {
			return rec, nil, errors.New("replica changed during publication")
		}
	}
	added := make(map[string]slot, len(missing))
	for _, k := range missing {
		if versions[k].Size != from[k].Size {
			return rec, nil, errors.New("replica publication size mismatch")
		}
		added[k] = versions[k]
	}
	if err := j.readBack(ctx, objects, added, prior); err != nil {
		return rec, nil, err
	}
	sizes := make(map[string]int64, len(objects))
	for k, obj := range objects {
		sizes[k] = obj.Size
	}
	verified, err := verifyFrozen(ctx, j.Bucket, j.opts.Key, j.stage, filepath.Join(j.stage, "replica"), sizes, j.policy)
	if err != nil {
		return rec, nil, fmt.Errorf("replica restore: %w", err)
	}
	if verified.CheckpointSHA256 != c.CheckpointSHA256 || !slices.Equal(verified.Keys, c.Keys) {
		return rec, nil, errors.New("replica coverage mismatch")
	}
	rec.inventory = inventory{Bucket: j.Bucket, Endpoint: j.Replica, Checkpoint: c.CheckpointSHA256, Objects: objects}
	return rec, versions, nil
}

func stable(ctx context.Context, r reader, versions bool, prior map[string]slot) error {
	now, err := r.list(ctx, versions)
	if err != nil {
		return err
	}
	if !maps.Equal(now, prior) {
		return errors.New("inventory changed during restore")
	}
	return nil
}
