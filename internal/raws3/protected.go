package raws3

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore"
	"go.kenn.io/kit/objectstore/local"
	"go.kenn.io/kit/safefileio"
)

const (
	encryptedRoot = EncryptedPrefix + "/"
	// MaxWireBytes includes the age envelope for the largest plaintext object.
	MaxWireBytes = MaxObjectBytes + envelopeOverhead
)

var encryptedEntry = regexp.MustCompile(`^(?:objects/[0-9a-f]{64}|commits/[0-9a-f]{64}/([0-9]{20}))$`)

// ValidProtectedKey limits replica paths to the marker and encrypted archive layout.
func ValidProtectedKey(key string) bool {
	if key == modeKey {
		return true
	}
	name, ok := strings.CutPrefix(key, encryptedRoot)
	if !ok {
		return false
	}
	if snapshotRecord.MatchString(name) {
		return true
	}
	match := encryptedEntry.FindStringSubmatch(name)
	if match == nil {
		return false
	}
	if match[1] == "" {
		return true
	}
	generation, err := strconv.ParseInt(match[1], 10, 64)
	return err == nil && generation > 0
}

// OpenFrozenReader reads only the given full bucket keys from a private directory.
// The caller must keep those files stable for the lifetime of the reader.
func OpenFrozenReader(ctx context.Context, bucket, keyPath, checkpointPath, dir string, sizes map[string]int64) (*Store, error) {
	if !bucketRE.MatchString(bucket) || checkpointPath == "" {
		return nil, errors.New("expected an archive bucket and signed checkpoint")
	}
	id, err := rawsync.NewAuthIdentity(EncryptedPrefix, bucket)
	if err != nil {
		return nil, err
	}
	keys, err := readKeys(ctx, keyPath)
	if err != nil {
		return nil, err
	}
	if len(keys.signer) != 0 {
		return nil, errors.New("frozen archive requires a reader or recovery key")
	}
	if err := safefileio.ValidatePrivateDir(dir); err != nil {
		return nil, err
	}
	files, err := local.New(dir)
	if err != nil {
		return nil, err
	}
	for key, size := range sizes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if size <= 0 || size > MaxWireBytes || !ValidProtectedKey(key) {
			return nil, errors.New("invalid frozen archive inventory entry")
		}
	}
	root := frozenBackend{files: files, sizes: maps.Clone(sizes), keys: slices.Sorted(maps.Keys(sizes))}
	objects := root
	objects.prefix = encryptedRoot
	s := &Store{id: id, keys: keys, checkpoint: checkpointPath, objects: objects, mode: root, readOnly: true}
	if err := s.CheckRemovalMode(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

type frozenBackend struct {
	files  *local.Store
	sizes  map[string]int64
	keys   []string
	prefix string
}

func (b frozenBackend) Inspect(ctx context.Context, key string) (objectstore.Metadata, error) {
	full := b.prefix + key
	size, found := b.sizes[full]
	if !found {
		return objectstore.Metadata{}, objectstore.ErrNotFound
	}
	meta, err := b.files.Inspect(ctx, full)
	if err != nil {
		return objectstore.Metadata{}, err
	}
	if meta.Size != size {
		return objectstore.Metadata{}, errors.New("frozen object size changed")
	}
	meta.Key = key
	return meta, nil
}

func (b frozenBackend) OpenRange(ctx context.Context, key, revision string, offset, length int64) (io.ReadCloser, error) {
	if _, err := b.Inspect(ctx, key); err != nil {
		return nil, err
	}
	return b.files.OpenRange(ctx, b.prefix+key, revision, offset, length)
}

func (b frozenBackend) ListPage(ctx context.Context, prefix, token string, limit int) (objectstore.Page, error) {
	var page objectstore.Page
	if err := ctx.Err(); err != nil {
		return page, err
	}
	start := b.prefix + prefix
	first, _ := slices.BinarySearch(b.keys, max(start, token))
	for _, full := range b.keys[first:] {
		if !strings.HasPrefix(full, start) {
			break
		}
		if len(page.Objects) == limit {
			page.NextToken = full
			break
		}
		page.Objects = append(page.Objects, objectstore.Metadata{Key: strings.TrimPrefix(full, b.prefix), Size: b.sizes[full]})
	}
	return page, nil
}

func (frozenBackend) Publish(context.Context, string, io.ReadSeeker, int64, [32]byte) (objectstore.Receipt, error) {
	return objectstore.Receipt{}, errors.New("frozen archive is read-only")
}

// Coverage names the complete set of keys required for recovery. Orphan
// uploads are excluded. The caller separately checks retention on these
// exact versions and revalidates the inventory before signing.
type Coverage struct {
	Heads            int
	Revisions        int
	Snapshots        int
	CheckpointSHA256 string
	Keys             []string
}

type protectionCatalog struct {
	history []Revision
	heads   []Revision
	signed  []byte
}

func (s *Store) protectedCatalog(ctx context.Context) (protectionCatalog, error) {
	if s.keys == nil || !s.ReadOnly() || s.checkpoint == "" || s.catalogFile != "" {
		return protectionCatalog{}, errors.New("protection requires an uncached encrypted reader with a signed checkpoint")
	}
	if err := s.CheckRemovalMode(ctx); err != nil {
		return protectionCatalog{}, err
	}
	pins, signed, err := s.readCheckpoint(ctx)
	if err != nil {
		return protectionCatalog{}, err
	}
	history, err := s.Catalog(ctx)
	if err != nil {
		return protectionCatalog{}, err
	}
	heads, err := exactHeads(history, pins)
	if err != nil {
		return protectionCatalog{}, err
	}
	return protectionCatalog{history: history, heads: heads, signed: signed}, nil
}

// RecoveryKeys derives only the payload keys needed by the selected restore.
// A frozen reader needs the marker, all commit metadata and the named snapshot
// (if any) on disk. Unrelated payloads and snapshots need not be available.
func (s *Store) RecoveryKeys(ctx context.Context, manifestID, snapshotID string) ([]string, error) {
	if manifestID != "" && snapshotID != "" {
		return nil, errors.New("choose either a manifest or a snapshot")
	}
	catalog, err := s.protectedCatalog(ctx)
	if err != nil {
		return nil, err
	}
	selected := catalog.heads
	switch {
	case snapshotID != "":
		index, err := s.readSnapshot(ctx, snapshotID)
		if err != nil {
			return nil, err
		}
		selected, err = index.selectRevisions(catalog.history)
		if err != nil {
			return nil, err
		}
	case manifestID != "":
		i := slices.IndexFunc(catalog.history, func(r Revision) bool { return r.ID == manifestID })
		if i < 0 {
			return nil, errors.New("no matching S3 commits")
		}
		selected = catalog.history[i : i+1]
	}
	keys := make(map[string]struct{})
	for _, rev := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, entry := range rev.Manifest.Entries {
			for _, ref := range entry.Objects {
				keys[encryptedRoot+s.objectKey(ref.SHA256)] = struct{}{}
			}
		}
	}
	return slices.Sorted(maps.Keys(keys)), nil
}

// VerifyProtection authenticates history, verifies every referenced payload
// and exercises the normal restore path for all heads and each named snapshot.
func (s *Store) VerifyProtection(ctx context.Context, work string, issuer ed25519.PublicKey) (Coverage, error) {
	if err := safefileio.ValidatePrivateDir(work); err != nil {
		return Coverage{}, err
	}
	catalog, err := s.protectedCatalog(ctx)
	if err != nil {
		return Coverage{}, err
	}
	if len(issuer) != ed25519.PublicKeySize || bytes.Equal(issuer, s.keys.public) {
		return Coverage{}, errors.New("protection requires an issuer distinct from the archive writer")
	}
	heads, history, signed := catalog.heads, catalog.history, catalog.signed
	if err := s.verifyRestore(ctx, work, heads); err != nil {
		return Coverage{}, fmt.Errorf("restore current archive: %w", err)
	}
	snapshots, err := s.listSnapshotRecords(ctx)
	if err != nil {
		return Coverage{}, err
	}
	if err := s.verifySnapshots(ctx, work, snapshots, history); err != nil {
		return Coverage{}, err
	}
	keys, err := s.verifyReferences(ctx, history, snapshots)
	if err != nil {
		return Coverage{}, err
	}
	if err := s.CheckRemovalMode(ctx); err != nil {
		return Coverage{}, err
	}
	_, latest, err := s.readCheckpoint(ctx)
	if err != nil {
		return Coverage{}, err
	}
	if !bytes.Equal(signed, latest) {
		return Coverage{}, errors.New("signed checkpoint changed during verification")
	}
	return Coverage{
		Heads: len(heads), Revisions: len(history), Snapshots: len(snapshots),
		CheckpointSHA256: fmt.Sprintf("%x", sha256.Sum256(signed)), Keys: keys,
	}, nil
}

// The writer can append a new head after the last sorted listing, so order
// is immaterial. A browsing checkpoint may lag; a protection receipt may not.
func exactHeads(history []Revision, pins []checkpointHead) ([]Revision, error) {
	heads := make([]Revision, 0, len(pins))
	wanted := make(map[checkpointHead]bool, len(pins))
	for _, pin := range pins {
		if wanted[pin] {
			return nil, errors.New("signed checkpoint contains duplicate heads")
		}
		wanted[pin] = true
	}
	for _, rev := range history {
		if rev.Manifest.Kind != rawsync.ManifestSnapshot {
			return nil, errors.New("unexpected removal in protected history")
		}
		if rev.Latest {
			heads = append(heads, rev)
			delete(wanted, checkpointHead{rev.ID, rev.Generation})
		}
	}
	if len(heads) == 0 || len(heads) != len(pins) || len(wanted) != 0 {
		return nil, errors.New("signed checkpoint must pin exactly the current heads")
	}
	return heads, nil
}

func (s *Store) verifyRestore(ctx context.Context, work string, selected []Revision) (err error) {
	dir, err := os.MkdirTemp(work, ".verify-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	_, err = s.restoreRevisions(ctx, filepath.Join(dir, "restore"), selected)
	return err
}

func (s *Store) verifySnapshots(ctx context.Context, work string, keys []string, history []Revision) error {
	if len(keys) == 0 {
		return nil
	}
	byID := indexRevisions(history)
	for _, key := range keys {
		index, err := s.readSnapshot(ctx, strings.TrimPrefix(key, snapshotPrefix))
		if err != nil {
			return err
		}
		members, err := index.selectByID(byID)
		if err != nil {
			return err
		}
		if err := s.verifyRestore(ctx, work, members); err != nil {
			return fmt.Errorf("restore protected snapshot: %w", err)
		}
	}
	return nil
}

func (s *Store) verifyReferences(ctx context.Context, history []Revision, snapshots []string) ([]string, error) {
	keys := []string{modeKey}
	for _, name := range snapshots {
		keys = append(keys, encryptedRoot+name)
	}
	// The joint restore has already authenticated every object referenced
	// by a current revision. Read each historical-only payload once.
	refs := make(map[rawsync.ObjectRef]bool)
	for _, rev := range history {
		keys = append(keys, encryptedRoot+s.commitKey(rev.Manifest, rev.Generation))
		for _, file := range rev.Manifest.Entries {
			for _, ref := range file.Objects {
				refs[ref] = refs[ref] || rev.Latest
			}
		}
	}
	for ref, restored := range refs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !restored {
			if _, err := s.CopyObject(ctx, s.id.TenantID, ref, io.Discard); err != nil {
				return nil, fmt.Errorf("verify historical content: %w", err)
			}
		}
		keys = append(keys, encryptedRoot+s.objectKey(ref.SHA256))
	}
	slices.Sort(keys)
	return keys, nil
}
