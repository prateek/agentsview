package raws3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"log"
	"strings"
	"time"

	"filippo.io/age"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore"
	"golang.org/x/sync/errgroup"
)

// PollMemo belongs to one serial polling job. It never stores entries or
// object bytes. A new reader credential or archive identity starts cold.
type PollMemo struct {
	binding [sha256.Size]byte
	rows    commitMemo
}

// PollCatalog returns complete heads and ancestry only for older slots.
// Ordinary catalog and recovery calls never consume polling summaries.
func (s *Store) PollCatalog(ctx context.Context, memo *PollMemo, credentials [sha256.Size]byte) ([]Revision, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if !s.ReadOnly() {
		return nil, errors.New("polling requires a read-only S3 archive")
	}
	if memo == nil {
		return s.history(ctx, "", nil)
	}
	h := sha256.New()
	h.Write(credentials[:])
	h.Write([]byte(s.binding()))
	if s.keys != nil {
		// Two reader identities can share the same archive binding.
		switch id := s.keys.identity.(type) {
		case *age.HybridIdentity:
			h.Write([]byte(id.Recipient().String()))
		case *age.X25519Identity:
			h.Write([]byte(id.Recipient().String()))
		default:
			return s.history(ctx, "", nil)
		}
	}
	binding := [sha256.Size]byte(h.Sum(nil))
	if memo.binding != binding || memo.rows == nil {
		*memo = PollMemo{binding: binding, rows: make(commitMemo)}
	}
	return s.history(ctx, "", memo.rows)
}

// Commit checks need ancestry, not transcript entries.
type commitMemo map[catalogKey]Revision

func (memo commitMemo) remember(key catalogKey, r Revision) {
	if memo == nil || key == (catalogKey{}) {
		return
	}
	if len(memo) >= maxCatalogRows {
		if _, ok := memo[key]; !ok {
			clear(memo)
		}
	}
	r.Manifest.Entries = nil
	memo[key] = r
}

func manifestLimit() int64 {
	return int64(rawsync.DefaultManifestLimits().MaxCanonicalBytes) + 65
}

func (s *Store) decodeCommit(b []byte) (Revision, error) {
	if len(b) <= 65 || b[64] != '\n' {
		return Revision{}, errors.New("invalid S3 commit")
	}
	c, err := rawsync.ParseCanonicalManifest(s.id, string(b[:64]), b[65:], rawsync.DefaultManifestLimits())
	if err != nil {
		return Revision{}, err
	}
	return Revision{ID: c.ManifestID, Manifest: c.Manifest}, CheckSourceSize(c.Manifest.Entries)
}

type listedCommit struct {
	row  objectstore.Metadata
	key  catalogKey
	wire []byte
}

func (s *Store) readCommit(ctx context.Context, m *listedCommit, cached []byte, save bool) (Revision, error) {
	if len(cached) != 0 && int64(len(cached)) == m.row.Size {
		b, err := s.openMetadata(m.row.Key, bytes.NewReader(cached), manifestLimit())
		if err == nil {
			if r, err := s.decodeCommit(b); err == nil {
				m.wire = cached
				return r, nil
			}
		}
	}
	var capture *bytes.Buffer
	if save && m.key != (catalogKey{}) {
		capture = &bytes.Buffer{}
	}
	b, err := s.readWire(ctx, m.row, manifestLimit(), capture)
	if err != nil {
		return Revision{}, err
	}
	r, err := s.decodeCommit(b)
	if err == nil && capture != nil {
		m.wire = capture.Bytes()
	}
	return r, err
}

// Metadata GETs can overlap. Sequence and parent validation below still runs
// in canonical listing order, after every fetch has succeeded.
func (s *Store) fetchCommits(ctx context.Context, items []listedCommit, source string, memo commitMemo) ([]Revision, error) {
	var cache catalogWires
	if source == "" && s.catalogFile != "" {
		cache = loadCatalog(ctx, s.catalogFile)
	}
	revs := make([]Revision, len(items))
	workers, workCtx := errgroup.WithContext(ctx)
	workers.SetLimit(8)
	for i := range items {
		if workCtx.Err() != nil {
			break
		}
		item := &items[i]
		if rev, ok := memo[item.key]; ok {
			// A poll must reload a former ancestor if its successor vanishes.
			historical := s.ReadOnly() && i+1 < len(items) && items[i+1].row.Key == s.commitKey(rev.Manifest, rev.Generation+1)
			if source != "" || historical {
				revs[i] = rev
				continue
			}
		}
		workers.Go(func() error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			r, err := s.readCommit(workCtx, item, cache[item.key], cache != nil)
			revs[i] = r
			return err
		})
	}
	err := workers.Wait()
	if cache != nil {
		persistProgress(ctx, s.catalogFile, cache, items)
	}
	if err != nil {
		return nil, err
	}
	return revs, ctx.Err()
}

// Keep validated slots across incomplete scans. The next attempt must still
// list the entire bucket and verify all chains and rollback pins.
func persistProgress(ctx context.Context, name string, previous catalogWires, items []listedCommit) {
	next := make(catalogWires, len(items))
	changed := false
	for _, item := range items {
		if item.key == (catalogKey{}) {
			continue
		}
		prior := previous[item.key]
		if item.wire != nil {
			next[item.key] = item.wire
			changed = changed || !bytes.Equal(prior, item.wire)
		} else if prior != nil {
			next[item.key] = prior
		}
	}
	if !changed {
		return
	}
	// Finish just the private local checkpoint when the network budget expires.
	checkpoint, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := next.save(checkpoint, name); err != nil {
		log.Print("warning: S3 catalog cache unavailable, next scan may refetch history")
	}
}

func (s *Store) decodeHistory(ctx context.Context, rows catalogRows, source string, memo commitMemo) ([]Revision, error) {
	binding := s.binding()
	items := make([]listedCommit, 0, len(rows.entries))
	for _, row := range rows.entries {
		if s.checkpoint == "" && !strings.HasPrefix(row.Key, source) {
			continue
		}
		items = append(items, listedCommit{row: row, key: cacheKey(binding, row)})
	}
	revs, err := s.fetchCommits(ctx, items, source, memo)
	if err != nil {
		return nil, err
	}
	for i := range revs {
		rev := &revs[i]
		rev.Generation, rev.Latest = 1, true
		parent := ""
		if i > 0 && sourcePrefix(revs[i-1].Manifest) == sourcePrefix(rev.Manifest) {
			prev := &revs[i-1]
			prev.Latest = false
			parent = prev.ID
			rev.Generation = prev.Generation + 1
		}
		if s.commitKey(rev.Manifest, rev.Generation) != items[i].row.Key || rev.Manifest.ExpectedParentReceipt != parent {
			return nil, errors.New("S3 source sequence or parent mismatch")
		}
		// Bound the per-job working set independently of archive size.
		// Source keys can be 4 KiB, so skip unusually long ones.
		if !s.ReadOnly() || (len(memo) < 2048 && len(rev.Manifest.SourceKey) <= 512) {
			memo.remember(items[i].key, *rev)
		}
	}
	return revs, nil
}
