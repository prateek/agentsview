package nativeevict

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3protect"
)

// Protection identifies the operator's trust anchor and a short-lived receipt
// from the replica custodian. The signing key never belongs on the sender.
type Protection struct {
	PublicKeyPath string
	ReceiptPath   string
	policyDigest  *[sha256.Size]byte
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
	receipt, err := s3protect.ReadReceipt(ctx, p.ReceiptPath)
	if err != nil {
		return errors.New("cannot read signed replica retention receipt")
	}
	hash, err := replica.ProtectionCheckpoint(ctx, rev, policy.PublicKey)
	if err != nil {
		return errors.New("cannot confirm current signed checkpoint with independent retention authority")
	}
	return policy.Verify(receipt, replica.Identity().DeviceID, replica.Endpoint(), hash, time.Now())
}

// Pin the trust configuration for the whole invocation. A replacement
// policy must not lower the threshold between recovery and removal.
func (p *Protection) loadPolicy(ctx context.Context) (*s3protect.Policy, error) {
	policy, digest, err := s3protect.LoadPolicy(ctx, p.PublicKeyPath)
	if err != nil {
		return nil, err
	}
	if p.policyDigest != nil && *p.policyDigest != digest {
		return nil, errors.New("replica trust policy changed during verification")
	}
	p.policyDigest = &digest
	return &policy, nil
}
