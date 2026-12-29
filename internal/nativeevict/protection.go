package nativeevict

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"time"

	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/kit/safefileio"
)

// Protection identifies the operator's trust anchor and a short-lived receipt
// from the replica custodian. The signing key never belongs on the sender.
type Protection struct {
	PublicKeyPath string
	ReceiptPath   string
	policyDigest  *[sha256.Size]byte
}

const (
	receiptDomain     = "agentsview-replica-retention-v1\x00"
	maxEvidenceSize   = 4096
	maxReceiptSeconds = 15 * 60
)

type retentionPolicy struct {
	PublicKey        []byte `json:"public_key"`
	MinimumRemaining int64  `json:"minimum_remaining_seconds"`
}

type retentionProof struct {
	Bucket      string `json:"bucket"`
	Endpoint    string `json:"endpoint"`
	Checkpoint  string `json:"checkpoint_sha256"`
	Inventory   string `json:"inventory_sha256"`
	Verified    int64  `json:"verified_at"`
	Expires     int64  `json:"expires_at"`
	RetainUntil int64  `json:"retain_until"`
}

// Check reopens the evidence for each decision, including after the restore
// and dependency scan. The signed checkpoint commits to every head and, through
// each manifest, the original content and its ancestry.
func (p *Protection) Check(ctx context.Context, replica *raws3.Store, rev raws3.Revision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if replica == nil || p.PublicKeyPath == "" || p.ReceiptPath == "" {
		return errors.New("native removal requires a trusted protection public key and signed retention receipt")
	}
	policy, err := p.loadPolicy(ctx)
	if err != nil {
		return err
	}
	receipt, err := readProtectionFile(ctx, p.ReceiptPath)
	if err != nil {
		return errors.New("cannot read signed replica retention receipt")
	}
	hash, err := replica.ProtectionCheckpoint(ctx, rev, policy.PublicKey)
	if err != nil {
		return errors.New("cannot confirm current signed checkpoint with independent retention authority")
	}
	return policy.verify(receipt, replica.Identity().DeviceID, replica.Endpoint(), hash, time.Now())
}

// Pin the trust configuration for the whole invocation. A replacement
// policy must not lower the threshold between recovery and removal.
func (p *Protection) loadPolicy(ctx context.Context) (*retentionPolicy, error) {
	policyData, err := readProtectionFile(ctx, p.PublicKeyPath)
	if err != nil {
		return nil, errors.New("cannot read replica trust policy")
	}
	var policy retentionPolicy
	if json.Unmarshal(policyData, &policy, json.RejectUnknownMembers(true)) != nil || len(policy.PublicKey) != ed25519.PublicKeySize || policy.MinimumRemaining <= 0 {
		return nil, errors.New("invalid replica trust policy")
	}
	digest := sha256.Sum256(policyData)
	if p.policyDigest != nil && *p.policyDigest != digest {
		return nil, errors.New("replica trust policy changed during verification")
	}
	p.policyDigest = &digest
	return &policy, nil
}

func (p retentionPolicy) verify(receipt []byte, bucket, endpoint string, hash [sha256.Size]byte, now time.Time) error {
	if len(receipt) <= ed25519.SignatureSize || len(p.PublicKey) != ed25519.PublicKeySize ||
		!ed25519.Verify(p.PublicKey, append([]byte(receiptDomain), receipt[ed25519.SignatureSize:]...), receipt[:ed25519.SignatureSize]) {
		return errors.New("invalid replica retention signature")
	}
	var proof retentionProof
	if json.Unmarshal(receipt[ed25519.SignatureSize:], &proof, json.RejectUnknownMembers(true)) != nil ||
		proof.Bucket != bucket || proof.Endpoint != endpoint || proof.Checkpoint != hex.EncodeToString(hash[:]) {
		return errors.New("retention receipt does not cover this archive, replica and checkpoint")
	}
	if digest, err := hex.DecodeString(proof.Inventory); err != nil || len(digest) != sha256.Size {
		return errors.New("missing or malformed protected inventory digest")
	}
	if proof.Verified <= 0 || proof.Verified > now.Unix() || proof.Expires <= now.Unix() || proof.Expires-proof.Verified > maxReceiptSeconds {
		return errors.New("retention receipt is stale or outside its validity period")
	}
	// The deadline is an exact Unix second. Count only full seconds left.
	first := now.Unix()
	if now.Nanosecond() != 0 {
		first++
	}
	if p.MinimumRemaining <= 0 || proof.RetainUntil < proof.Expires || proof.RetainUntil-first < p.MinimumRemaining {
		return errors.New("replica protection ends before the required retention horizon")
	}
	return nil
}

func readProtectionFile(ctx context.Context, path string) ([]byte, error) {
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
	data, err := io.ReadAll(io.LimitReader(file, maxEvidenceSize+1))
	if err = errors.Join(err, file.Close()); err != nil {
		return nil, err
	}
	if len(data) > maxEvidenceSize {
		return nil, errors.New("oversized replica evidence")
	}
	return data, nil
}
