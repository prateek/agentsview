package s3protect

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/httputil"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

const (
	maxCheckpoint  = 16 << 20
	maxInventory   = 256 << 20
	policyName     = "policy.json"
	signingName    = "issuer.seed"
	settingsName   = "archive.json"
	inventoryName  = "inventory.json"
	checkpointName = "checkpoint"
	receiptName    = "receipt"
	anchorName     = "anchor"
)

var bucketName = regexp.MustCompile("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")

type archive struct {
	Bucket  string `json:"bucket"`
	Primary string `json:"primary"`
	Replica string `json:"replica"`
}

func endpoint(raw string, allowHTTP bool) (string, error) {
	u, err := httputil.ParseDestination(strings.TrimRight(raw, "/"))
	if err != nil || u.Path != "" || len(raw) > 1024 ||
		u.Scheme != "https" && (!allowHTTP || u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") {
		return "", errors.New("expected a bare HTTPS endpoint or explicitly enabled loopback test endpoint")
	}
	return u.String(), nil
}

func bind(bucket, src, dst string, insecure bool) (archive, error) {
	var a archive
	if !bucketName.MatchString(bucket) {
		return a, errors.New("invalid archive bucket name")
	}
	source, err := endpoint(src, insecure)
	if err != nil {
		return a, fmt.Errorf("primary: %w", err)
	}
	target, err := endpoint(dst, insecure)
	if err != nil {
		return a, fmt.Errorf("replica: %w", err)
	}
	first, e1 := EndpointIdentity(source)
	second, e2 := EndpointIdentity(target)
	if e1 != nil || e2 != nil || first == second {
		return a, errors.New("two distinct valid endpoints are required")
	}
	return archive{Bucket: bucket, Primary: source, Replica: target}, nil
}

// Construct all files under a private sibling, then publish by exclusive rename.
func publish(ctx context.Context, dest string, files map[string][]byte, dirs ...string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := filepath.Dir(filepath.Clean(dest))
	stage, err := os.MkdirTemp(parent, ".protection-*")
	if err != nil {
		return err
	}
	defer func() {
		if stage != "" {
			err = errors.Join(err, os.RemoveAll(stage))
		}
	}()
	// MkdirTemp alone leaves an inherited ACL on Windows. Protect the
	// empty staging directory before creating any confidential files.
	if err := safefileio.EnsurePrivateDirShallow(stage); err != nil {
		return err
	}
	for _, dir := range dirs {
		if err := safefileio.EnsurePrivateDirShallow(filepath.Join(stage, dir)); err != nil {
			return err
		}
	}
	for name, data := range files {
		if err := atomicfile.WriteNew(filepath.Join(stage, name), data, atomicfile.WithPrivate()); err != nil {
			return err
		}
	}
	if err := atomicfile.SyncDir(stage); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := atomicfile.RenameNoReplace(stage, dest); err != nil {
		return err
	}
	stage = ""
	return atomicfile.SyncDir(parent)
}

// Init enrolls one logical archive. Seed and policy are not interchangeable.
// Only the public policy may leave the verifier for installation on a sender.
func Init(ctx context.Context, dir, bucket, src, dst string, minimum time.Duration, insecure bool) error {
	if dir == "" || minimum <= 0 || minimum%time.Second != 0 {
		return errors.New("provide a new state directory and a positive whole-second minimum retention")
	}
	a, err := bind(bucket, src, dst, insecure)
	if err != nil {
		return err
	}
	cfg, err := json.Marshal(a)
	if err != nil {
		return err
	}
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	trust, err := json.Marshal(Policy{PublicKey: pub, MinimumRemaining: int64(minimum / time.Second)})
	if err != nil {
		return err
	}
	return publish(ctx, dir, map[string][]byte{
		settingsName: cfg, policyName: trust, signingName: key.Seed(), anchorName: []byte("initial"), ".lock": {},
	}, "records")
}

type pin struct {
	Version string    `json:"version_id"`
	Digest  string    `json:"sha256"`
	Size    int64     `json:"size"`
	Until   time.Time `json:"retain_until"`
}

type inventory struct {
	Bucket     string         `json:"bucket"`
	Endpoint   string         `json:"endpoint"`
	Checkpoint string         `json:"checkpoint_sha256"`
	Objects    map[string]pin `json:"objects"`
}

func (inv inventory) earliest() (int64, error) {
	if len(inv.Objects) == 0 || len(inv.Objects) > maxKeys {
		return 0, errors.New("invalid recovery inventory size")
	}
	var first time.Time
	for k, p := range inv.Objects {
		if !validKey(k) || p.Size < 1 || p.Size > maxWireBytes || p.Version == "" || p.Version == "null" || len(p.Version) > 1024 || !validDigest(p.Digest) || p.Until.IsZero() {
			return 0, errors.New("invalid recovery inventory entry")
		}
		if first.IsZero() || p.Until.Before(first) {
			first = p.Until
		}
	}
	return first.Unix(), nil
}

type record struct {
	inventory
	checkpoint []byte
	proof      receipt
}

// The trusted public key comes from the operator, never from the recovery record.
func readRecord(ctx context.Context, dir string, policy Policy) (record, error) {
	var rec record
	if err := safefileio.ValidatePrivateDir(dir); err != nil {
		return rec, errors.New("recovery record directory missing or unsafe")
	}
	wire, err := ReadReceipt(ctx, filepath.Join(dir, receiptName))
	if err != nil {
		return rec, errors.New("cannot read recovery record signature")
	}
	rec.proof, err = policy.authenticate(wire)
	if err != nil {
		return rec, err
	}
	data, err := readPrivate(ctx, filepath.Join(dir, inventoryName), maxInventory)
	if err != nil || filepath.Base(filepath.Clean(dir)) != rec.proof.Inventory || hash(data) != rec.proof.Inventory || json.Unmarshal(data, &rec.inventory, json.RejectUnknownMembers(true)) != nil {
		return rec, errors.New("missing or corrupt signed recovery inventory")
	}
	rec.checkpoint, err = readPrivate(ctx, filepath.Join(dir, checkpointName), maxCheckpoint)
	if err != nil || hash(rec.checkpoint) != rec.Checkpoint || rec.Checkpoint != rec.proof.Checkpoint ||
		rec.Bucket != rec.proof.Bucket || rec.Endpoint != rec.proof.Endpoint || !bucketName.MatchString(rec.Bucket) {
		return rec, errors.New("signed recovery record identity or checkpoint mismatch")
	}
	first, err := rec.earliest()
	if err != nil || first != rec.proof.RetainUntil {
		return rec, errors.New("signed recovery record retention mismatch")
	}
	return rec, nil
}

func currentRecord(ctx context.Context, dir string, p Policy, wire []byte) (record, error) {
	proof, err := p.authenticate(wire)
	if err != nil {
		return record{}, err
	}
	r, err := readRecord(ctx, filepath.Join(dir, "records", proof.Inventory), p)
	if err != nil {
		return record{}, err
	}
	if proof.Inventory != r.proof.Inventory || proof.Checkpoint != r.Checkpoint || proof.Endpoint != r.Endpoint ||
		proof.Bucket != r.Bucket || proof.RetainUntil != r.proof.RetainUntil {
		return record{}, errors.New("current receipt disagrees with recovery record")
	}
	r.proof = proof
	return r, nil
}

func (r record) persist(ctx context.Context, dir string, policy Policy, key ed25519.PrivateKey) ([]byte, error) {
	data, err := json.Marshal(r.inventory, json.Deterministic(true))
	if err != nil || len(data) > maxInventory {
		return nil, errors.New("cannot encode bounded recovery inventory")
	}
	first, err := r.earliest()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	proof := receipt{
		Bucket: r.Bucket, Endpoint: r.Endpoint, Checkpoint: r.Checkpoint, Inventory: hash(data),
		Verified: now.Unix(), Expires: now.Add(receiptLifetime).Unix(), RetainUntil: first,
	}
	wire, err := proof.sign(key)
	if err != nil {
		return nil, err
	}
	if err := policy.Verify(wire, r.Bucket, r.Endpoint, sha256.Sum256(r.checkpoint), now); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "records", proof.Inventory)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		if err := publish(ctx, path, map[string][]byte{inventoryName: data, receiptName: wire, checkpointName: r.checkpoint}); err != nil {
			return nil, err
		}
	}
	// A retry reuses an identical immutable record, but never trusts a damaged one.
	stored, err := currentRecord(ctx, dir, policy, wire)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(stored.checkpoint, r.checkpoint) {
		return nil, errors.New("persisted checkpoint mismatch")
	}
	return wire, nil
}
