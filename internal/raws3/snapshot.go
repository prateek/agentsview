package raws3

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/rawsync"
)

const (
	// PerSource records the result of a finite traversal of live files.
	PerSource = "per-source"
	// APFSSnapshot requires a single, externally mounted read-only APFS snapshot.
	APFSSnapshot   = "apfs-snapshot"
	snapshotPrefix = "snapshots/"
)

// Snapshot binds a complete scan to exact remote receipts, including unchanged
// sources. A later upload cannot change the chosen versions or add a member.
type Snapshot struct {
	ID          string    `json:"snapshot_id"`
	CompletedAt time.Time `json:"completed_at"`
	Consistency string    `json:"consistency"`
	Providers   []string  `json:"providers"`
	Manifests   []string  `json:"manifests"`
}

func (index Snapshot) validate(id string) error {
	if !snapshotRecord.MatchString(snapshotPrefix+id) || index.ID != id || index.CompletedAt.IsZero() ||
		(index.Consistency != PerSource && index.Consistency != APFSSnapshot) ||
		len(index.Providers) == 0 || len(index.Manifests) == 0 || len(index.Manifests) > 100000 {
		return errors.New("invalid or empty S3 snapshot")
	}
	return nil
}

func (index Snapshot) selectRevisions(catalog []Revision) ([]Revision, error) {
	return index.selectByID(indexRevisions(catalog))
}

func indexRevisions(catalog []Revision) map[string]Revision {
	byID := make(map[string]Revision, len(catalog))
	for _, rev := range catalog {
		byID[rev.ID] = rev
	}
	return byID
}

func (index Snapshot) selectByID(byID map[string]Revision) ([]Revision, error) {
	seen := make(map[string]bool, len(index.Manifests))
	selected := make([]Revision, 0, len(index.Manifests))
	for _, id := range index.Manifests {
		rev, ok := byID[id]
		if !ok || rev.Manifest.Kind != rawsync.ManifestSnapshot || !slices.Contains(index.Providers, string(rev.Manifest.Provider)) {
			return nil, errors.New("S3 snapshot references missing or unexpected source")
		}
		key := sourcePrefix(rev.Manifest)
		if seen[key] {
			return nil, errors.New("S3 snapshot contains multiple revisions of one source")
		}
		seen[key] = true
		selected = append(selected, rev)
	}
	return selected, nil
}

// CommitSnapshot proves that the acknowledged inventory can be materialized
// together before publishing the only record readers treat as a complete set.
// A failed pass can leave individual source generations, never a partial set.
func (s *Store) CommitSnapshot(ctx context.Context, index Snapshot, scratch string) error {
	if err := index.validate(index.ID); err != nil {
		return err
	}
	base, err := os.MkdirTemp(scratch, ".verify-snapshot-")
	if err != nil {
		return err
	}
	_, err = s.restoreSnapshot(ctx, filepath.Join(base, "tree"), index)
	if err = errors.Join(err, os.RemoveAll(base)); err != nil {
		return err
	}
	payload, err := json.Marshal(index)
	if err != nil {
		return err
	}
	return s.writeSnapshotRecord(ctx, snapshotPrefix+index.ID, payload)
}

func (s *Store) readSnapshot(ctx context.Context, id string) (Snapshot, error) {
	var index Snapshot
	if !snapshotRecord.MatchString(snapshotPrefix + id) {
		return index, errors.New("invalid S3 snapshot ID")
	}
	payload, err := s.readSnapshotRecord(ctx, snapshotPrefix+id)
	if err != nil {
		return index, err
	}
	if err := json.Unmarshal(payload, &index, json.RejectUnknownMembers(true)); err != nil {
		return index, errors.New("invalid S3 snapshot record")
	}
	return index, index.validate(id)
}

// Snapshots lists committed inventories independently of per-source heads.
func (s *Store) Snapshots(ctx context.Context) ([]Snapshot, error) {
	if s.checkpoint != "" {
		if _, err := s.Catalog(ctx); err != nil {
			return nil, err
		}
	}
	keys, err := s.listSnapshotRecords(ctx)
	if err != nil {
		return nil, err
	}
	indexes := make([]Snapshot, 0, len(keys))
	for _, key := range keys {
		index, err := s.readSnapshot(ctx, strings.TrimPrefix(key, snapshotPrefix))
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, index)
	}
	slices.SortFunc(indexes, func(a, b Snapshot) int { return a.CompletedAt.Compare(b.CompletedAt) })
	return indexes, nil
}

// RestoreSnapshot refuses to substitute newer revisions for missing members.
func (s *Store) RestoreSnapshot(ctx context.Context, dest, id string) (Report, error) {
	index, err := s.readSnapshot(ctx, id)
	if err != nil {
		return Report{}, err
	}
	return s.restoreSnapshot(ctx, dest, index)
}

func (s *Store) restoreSnapshot(ctx context.Context, dest string, index Snapshot) (Report, error) {
	catalog, err := s.Catalog(ctx)
	if err != nil {
		return Report{}, err
	}
	selected, err := index.selectRevisions(catalog)
	if err != nil {
		return Report{}, err
	}
	return s.restoreRevisions(ctx, dest, selected)
}
