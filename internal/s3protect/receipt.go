// Package s3protect verifies independently retained encrypted archives.
package s3protect

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"time"

	"go.kenn.io/kit/safefileio"
)

const (
	receiptDomain     = "agentsview-replica-retention-v1\x00"
	maxEvidenceSize   = 4096
	maxReceiptSeconds = 15 * 60
	receiptLifetime   = 10 * time.Minute
)

// Policy is provisioned separately from the receipts it authenticates.
type Policy struct {
	PublicKey        []byte `json:"public_key"`
	MinimumRemaining int64  `json:"minimum_remaining_seconds"`
}

type receipt struct {
	Bucket      string `json:"bucket"`
	Endpoint    string `json:"endpoint"`
	Checkpoint  string `json:"checkpoint_sha256"`
	Inventory   string `json:"inventory_sha256"`
	Verified    int64  `json:"verified_at"`
	Expires     int64  `json:"expires_at"`
	RetainUntil int64  `json:"retain_until"`
}

func readPrivate(ctx context.Context, path string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := safefileio.OpenCurrentUserFile(path)
	if err != nil {
		return nil, err
	}
	if err := safefileio.ValidatePrivateCurrentUserFile(file); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	// Windows can deny even a one-byte read while another process holds
	// the lock. Its empty file needs only a metadata check before TryLock.
	if limit == 0 {
		info, err := file.Stat()
		if err == nil && info.Size() != 0 {
			err = errors.New("expected an empty protection lock")
		}
		return nil, errors.Join(err, file.Close(), ctx.Err())
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err = errors.Join(err, file.Close(), ctx.Err()); err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("oversized replica evidence")
	}
	return data, nil
}

func ReadReceipt(ctx context.Context, path string) ([]byte, error) {
	return readPrivate(ctx, path, maxEvidenceSize)
}

func LoadPolicy(ctx context.Context, path string) (Policy, [sha256.Size]byte, error) {
	var p Policy
	data, err := readPrivate(ctx, path, maxEvidenceSize)
	if err != nil {
		return p, [sha256.Size]byte{}, errors.New("cannot read replica trust policy")
	}
	if json.Unmarshal(data, &p, json.RejectUnknownMembers(true)) != nil || len(p.PublicKey) != ed25519.PublicKeySize || p.MinimumRemaining <= 0 {
		return p, [sha256.Size]byte{}, errors.New("invalid replica trust policy")
	}
	return p, sha256.Sum256(data), nil
}

func hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, c := range s {
		if (c < 'a' || c > 'f') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func (r receipt) sign(signer ed25519.PrivateKey) ([]byte, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if len(data)+ed25519.SignatureSize > maxEvidenceSize {
		return nil, errors.New("retention receipt too large")
	}
	return append(ed25519.Sign(signer, append([]byte(receiptDomain), data...)), data...), nil
}

// Recovery authenticates a past record even after its removal authorization expires.
func (p Policy) authenticate(wire []byte) (receipt, error) {
	var proof receipt
	if len(wire) <= ed25519.SignatureSize || len(p.PublicKey) != ed25519.PublicKeySize ||
		!ed25519.Verify(p.PublicKey, append([]byte(receiptDomain), wire[ed25519.SignatureSize:]...), wire[:ed25519.SignatureSize]) {
		return proof, errors.New("invalid replica retention signature")
	}
	if json.Unmarshal(wire[ed25519.SignatureSize:], &proof, json.RejectUnknownMembers(true)) != nil ||
		!validDigest(proof.Inventory) || !validDigest(proof.Checkpoint) || proof.Bucket == "" || proof.Endpoint == "" ||
		proof.Verified <= 0 || proof.Expires <= proof.Verified || proof.Expires-proof.Verified > maxReceiptSeconds || proof.RetainUntil < proof.Expires {
		return proof, errors.New("invalid signed retention receipt")
	}
	return proof, nil
}

func (p Policy) Verify(wire []byte, bucket, endpoint string, digest [sha256.Size]byte, now time.Time) error {
	proof, err := p.authenticate(wire)
	if err != nil {
		return err
	}
	if proof.Bucket != bucket || proof.Endpoint != endpoint || proof.Checkpoint != hex.EncodeToString(digest[:]) {
		return errors.New("retention receipt does not cover this archive, replica and checkpoint")
	}
	if proof.Verified > now.Unix() || proof.Expires <= now.Unix() {
		return errors.New("retention receipt is stale or outside its validity period")
	}
	return p.checkDeadline(proof.RetainUntil, now)
}

func (p Policy) checkDeadline(until int64, now time.Time) error {
	// Count only full remaining seconds.
	first := now.Unix()
	if now.Nanosecond() != 0 {
		first++
	}
	if p.MinimumRemaining <= 0 || until < first || until-first < p.MinimumRemaining {
		return errors.New("replica protection ends before the required retention horizon")
	}
	return nil
}

func (p Policy) signer(ctx context.Context, path string) (ed25519.PrivateKey, error) {
	seed, err := readPrivate(ctx, path, ed25519.SeedSize)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("cannot load private receipt signing key")
	}
	key := ed25519.NewKeyFromSeed(seed)
	if !bytes.Equal(key[ed25519.SeedSize:], p.PublicKey) {
		return nil, errors.New("signing key does not match trust policy")
	}
	return key, nil
}
