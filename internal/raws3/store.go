// Package raws3 publishes provider snapshots into an isolated S3 bucket.
// One writer owns each bucket. The optional encrypted layout authenticates
// metadata and encrypts all session content before publication.
package raws3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"sync"

	"go.kenn.io/agentsview/internal/httputil"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore"
	"go.kenn.io/kit/objectstore/s3"
)

const (
	Prefix = "agentsview-raw-v1"
	// Keep this experiment on conditional single PUTs. Multipart checksum
	// support differs between providers.
	MaxObjectBytes  = 512 << 20
	maxCatalogBytes = 128 << 20
	maxCatalogRows  = 100000
)

// The archive needs conditional publication and reads. It never deletes remote data.
type objectBackend interface {
	objectstore.ReadStore
	Publish(context.Context, string, io.ReadSeeker, int64, [32]byte) (objectstore.Receipt, error)
	ListPage(context.Context, string, string, int) (objectstore.Page, error)
}

type Store struct {
	endpoint    string
	catalogFile string
	objects     objectBackend
	mode        objectBackend
	keys        *archiveKeys
	checkpoint  string
	readOnly    bool
	commitMu    sync.Mutex
	verified    commitMemo
	commits     *catalogSize // protected by commitMu, invalidated on uncertain writes
	id          rawsync.AuthIdentity
}

var bucketRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// Open configures one writer namespace. The device name is derived from
// the bucket so a fresh reader needs only the endpoint, bucket and credentials.
func Open(ctx context.Context, cfg s3.Config) (*Store, error) {
	return OpenWithKey(ctx, cfg, "", "")
}

// OpenWithKey uses an independent encrypted namespace when keyPath is set.
func OpenWithKey(ctx context.Context, cfg s3.Config, keyPath, checkpointPath string) (*Store, error) {
	return openStore(ctx, cfg, keyPath, checkpointPath, false)
}

// OpenReader disables publication even if the storage account has write
// permissions. Its binding names the endpoint, bucket and mode marker. For
// encrypted archives the marker authenticates the writer's public key and
// the full recipient set, independent of the supplied reader identity.
func OpenReader(ctx context.Context, cfg s3.Config, keyPath, checkpointPath string) (*Store, string, error) {
	store, err := openStore(ctx, cfg, keyPath, checkpointPath, true)
	if err != nil {
		return nil, "", err
	}
	return store, store.binding(), nil
}

func openStore(ctx context.Context, cfg s3.Config, keyPath, checkpointPath string, readOnly bool) (*Store, error) {
	store, err := prepareStore(ctx, cfg, keyPath, checkpointPath, readOnly)
	if err != nil {
		return nil, err
	}
	if err := store.CheckMode(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

// PrepareWatcher validates local settings without contacting the bucket.
// The watcher must call CheckMode before enrolling a destination or
// negotiating object references. Each publication checks the mode again.
func PrepareWatcher(ctx context.Context, cfg s3.Config, keyPath, checkpointPath string) (*Store, error) {
	return prepareStore(ctx, cfg, keyPath, checkpointPath, false)
}

func (s *Store) CheckMode(ctx context.Context) error {
	return s.checkMode(ctx, false)
}

func prepareStore(ctx context.Context, cfg s3.Config, keyPath, checkpointPath string, readOnly bool) (*Store, error) {
	if !bucketRE.MatchString(cfg.Bucket) {
		return nil, errors.New("invalid S3 bucket name (use lowercase letters, digits and hyphens)")
	}
	u, err := httputil.ParseDestination(cfg.Endpoint)
	if err != nil || u.Path != "" {
		return nil, errors.New("AWS_S3_ENDPOINT must be a bare endpoint URL")
	}
	cfg.Endpoint = u.String()
	loopback := u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"
	allowHTTP := cfg.AllowInsecureTransport && u.Scheme == "http" && loopback
	if u.Scheme != "https" && !allowHTTP {
		return nil, errors.New("S3 requires HTTPS except for explicit loopback tests")
	}
	cfg.Prefix = Prefix
	var keys *archiveKeys
	if keyPath != "" {
		keys, err = readKeys(ctx, keyPath)
		if err != nil {
			return nil, err
		}
		if readOnly && len(keys.signer) != 0 {
			return nil, errors.New("S3 reader requires a reader or recovery key, not a writer key")
		}
		cfg.Prefix = EncryptedPrefix
	} else if checkpointPath != "" {
		return nil, errors.New("S3 checkpoints require an encrypted archive key")
	}
	id, err := rawsync.NewAuthIdentity(cfg.Prefix, cfg.Bucket)
	if err != nil {
		return nil, err
	}
	cfg.PartBytes = MaxObjectBytes + envelopeOverhead
	cfg.ForcePathStyle = true
	cfg.AllowReadback = true
	client, err := s3.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	cfg.Prefix = ""
	mode, err := s3.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{endpoint: cfg.Endpoint, objects: client, mode: mode, id: id, keys: keys, checkpoint: checkpointPath, readOnly: readOnly}, nil
}

func (s *Store) inspectObject(ctx context.Context, tenant string, r rawsync.ObjectRef) (objectstore.Metadata, error) {
	var zero objectstore.Metadata
	if _, err := rawsync.NewObjectRef(r.SHA256, r.Length); err != nil {
		return zero, err
	}
	if tenant != s.id.TenantID || r.Length > MaxObjectBytes {
		return zero, errors.New("unexpected tenant or unsupported object size")
	}
	key := s.objectKey(r.SHA256)
	m, err := s.objects.Inspect(ctx, key)
	if err != nil {
		return zero, err
	}
	if (s.keys == nil && m.Size != r.Length) || (s.keys != nil && (m.Size <= r.Length || m.Size > r.Length+envelopeOverhead)) {
		return zero, objectstore.ErrChecksumMismatch
	}
	return m, nil
}

func (s *Store) CopyObject(ctx context.Context, tenant string, r rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	var zero rawsync.ObjectInfo
	m, err := s.inspectObject(ctx, tenant, r)
	if err != nil {
		return zero, err
	}
	digest := sha256.New()
	if m.Size != 0 {
		body, err := s.objects.OpenRange(ctx, m.Key, m.Revision, 0, m.Size)
		if err != nil {
			return zero, err
		}
		wire := &io.LimitedReader{R: body, N: m.Size + 1}
		reader, err := s.decrypt(wire)
		if err != nil {
			return zero, errors.Join(err, body.Close())
		}
		n, err := io.Copy(io.MultiWriter(dst, digest), io.LimitReader(reader, r.Length+1))
		if err = errors.Join(err, body.Close()); err != nil {
			return zero, err
		}
		if n != r.Length || wire.N != 1 {
			return zero, objectstore.ErrChecksumMismatch
		}
	}
	if hex.EncodeToString(digest.Sum(nil)) != r.SHA256 {
		return zero, objectstore.ErrChecksumMismatch
	}
	return rawsync.ObjectInfo{Ref: r}, nil
}

func (s *Store) MissingObjects(ctx context.Context, _ parser.AgentType, refs []rawsync.ObjectRef) ([]rawsync.ObjectRef, error) {
	var missing []rawsync.ObjectRef
	for _, r := range refs {
		// CommitManifest still authenticates every body immediately before publication.
		_, err := s.inspectObject(ctx, s.id.TenantID, r)
		if errors.Is(err, objectstore.ErrNotFound) {
			missing = append(missing, r)
		} else if err != nil {
			return nil, err
		}
	}
	return missing, nil
}

func (s *Store) UploadObject(ctx context.Context, _ parser.AgentType, r rawsync.ObjectRef, reader io.ReaderAt) error {
	if _, err := rawsync.NewObjectRef(r.SHA256, r.Length); err != nil {
		return err
	}
	if r.Length > MaxObjectBytes {
		return errors.New("raw S3 archive requires each object to fit 512 MiB")
	}
	if err := s.checkMode(ctx, true); err != nil {
		return err
	}
	src := io.NewSectionReader(reader, 0, r.Length)
	if s.keys != nil {
		return s.uploadEncrypted(ctx, r, src)
	}
	digest, err := hex.DecodeString(r.SHA256)
	if err != nil {
		return err
	}
	_, err = s.objects.Publish(ctx, s.objectKey(r.SHA256), src, r.Length, [32]byte(digest))
	return err
}

// Revision is a provider source generation, not a machine-wide atomic snapshot.
type Revision struct {
	ID         string           `json:"manifest_id"`
	Generation int64            `json:"generation"`
	Latest     bool             `json:"latest"`
	Manifest   rawsync.Manifest `json:"manifest"`
}

// SourceID is the stable per-source key shared by writer slots and reader progress.
func SourceID(m rawsync.Manifest) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(string(m.Provider)+"\x00"+m.ConfiguredRootID+"\x00"+m.SourceKey)))
}

func sourcePrefix(m rawsync.Manifest) string { return "commits/" + SourceID(m) + "/" }

func slot(m rawsync.Manifest, n int64) string { return fmt.Sprintf("%s%020d", sourcePrefix(m), n) }

// Catalog validates the complete per-source parent chains. Missing generations
// and divergent histories are hard failures, never a silent best effort.
func (s *Store) Catalog(ctx context.Context) ([]Revision, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	return s.history(ctx, "", nil)
}

type catalogSize struct {
	count int
	bytes int64
}

func (size *catalogSize) add(n int64) error {
	if size.count >= maxCatalogRows || n <= 0 || n > maxCatalogBytes-size.bytes {
		return rawsync.ErrCatalogFull
	}
	size.count++
	size.bytes += n
	return nil
}

type catalogRows struct {
	entries []objectstore.Metadata
	size    catalogSize
}

func (s *Store) listRows(ctx context.Context, prefix string) (catalogRows, error) {
	var rows catalogRows
	for token := ""; ; {
		page, err := s.objects.ListPage(ctx, prefix, token, 1000)
		if err != nil {
			return catalogRows{}, err
		}
		for _, m := range page.Objects {
			if err := rows.size.add(m.Size); err != nil {
				return catalogRows{}, err
			}
			rows.entries = append(rows.entries, m)
		}
		if page.NextToken == "" {
			break
		}
		if page.NextToken == token || len(page.Objects) == 0 {
			return catalogRows{}, errors.New("non-advancing S3 listing")
		}
		token = page.NextToken
	}
	sort.Slice(rows.entries, func(i, j int) bool { return rows.entries[i].Key < rows.entries[j].Key })
	return rows, nil
}

// A single writer measures all commit metadata once before its first
// publication. Later commits need only their source's chain unless the
// checkpoint requires verification of every source. Readers pass no source.
func (s *Store) history(ctx context.Context, source string, memo commitMemo) ([]Revision, error) {
	prefix := "commits/"
	if source != "" && s.checkpoint == "" && s.commits != nil {
		prefix = source
	}
	rows, err := s.listRows(ctx, prefix)
	if err != nil {
		return nil, err
	}
	if source != "" && prefix == "commits/" {
		size := rows.size
		s.commits = &size
	}
	if !s.ReadOnly() {
		if s.verified == nil {
			s.verified = make(commitMemo)
		}
		memo = s.verified
	}
	revs, err := s.decodeHistory(ctx, rows, source, memo)
	if err != nil {
		return nil, err
	}
	if err := s.checkCheckpoint(ctx, revs); err != nil {
		return nil, err
	}
	return revs, nil
}

// CheckSourceSize bounds the complete restored source, including companions
// and reused prefixes, even when only a small suffix needs uploading.
func CheckSourceSize(entries []rawsync.Entry) error {
	var total int64
	for _, entry := range entries {
		if entry.Length < 0 || entry.Length > MaxObjectBytes-total {
			return fmt.Errorf("%w: S3 archive requires each logical source generation to fit 512 MiB", rawsync.ErrInvalid)
		}
		total += entry.Length
	}
	return nil
}

// CommitManifest writes exactly one create-only record per source and generation.
// The record itself is the commit point. A retry recognizes the identical slot.
func (s *Store) CommitManifest(ctx context.Context, m rawsync.Manifest) (rawsync.CommitResult, error) {
	var zero rawsync.CommitResult
	if m.Kind == rawsync.ManifestTombstone {
		return zero, fmt.Errorf("%w: S3 archives cannot publish local removals", rawsync.ErrInvalid)
	}
	c, err := rawsync.ValidateAndCanonicalize(s.id, m, rawsync.DefaultManifestLimits())
	if err != nil {
		return zero, err
	}
	if err := CheckSourceSize(c.Manifest.Entries); err != nil {
		return zero, err
	}
	if err := s.checkMode(ctx, true); err != nil {
		return zero, err
	}
	for _, r := range c.Objects {
		if _, err = s.CopyObject(ctx, s.id.TenantID, r, io.Discard); err != nil {
			return zero, err
		}
	}
	// Workers share one catalog budget. Serialize the check and publication
	// even when no checkpoint file was requested.
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	history, err := s.history(ctx, s.commitPrefix(m), nil)
	if err != nil {
		return zero, err
	}
	result := rawsync.CommitResult{ManifestID: c.ManifestID, Receipt: c.ManifestID, Generation: 1}
	parent := ""
	for i := range history {
		prev := &history[i]
		if !prev.Latest || sourcePrefix(prev.Manifest) != sourcePrefix(m) {
			continue
		}
		if prev.ID == c.ManifestID {
			result.Generation = prev.Generation
			if err := s.advanceCheckpoint(ctx, history); err != nil {
				return zero, err
			}
			return result, nil
		}
		parent = prev.ID
		result.Generation = prev.Generation + 1
		prev.Latest = false
		break
	}
	if m.ExpectedParentReceipt != parent {
		return zero, rawsync.ErrParentConflict
	}
	data := append([]byte(c.ManifestID+"\n"), c.CanonicalJSON...)
	published, err := s.writeMetadata(ctx, s.commitKey(m, result.Generation), data, s.commits)
	if err != nil {
		s.commits = nil
		return zero, err
	}
	rev := Revision{ID: c.ManifestID, Generation: result.Generation, Latest: true, Manifest: c.Manifest}
	s.verified.remember(cacheKey(s.binding(), published), rev)
	history = append(history, rev)
	if err := s.advanceCheckpoint(ctx, history); err != nil {
		return zero, err
	}
	result.Created = true
	return result, nil
}

func (s *Store) Identity() rawsync.AuthIdentity { return s.id }
