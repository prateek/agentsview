package nativeevict

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetentionProofBindsIndependentArchiveAndFreshness(t *testing.T) {
	t.Parallel()
	const now = 1700000000
	public, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	policy := retentionPolicy{PublicKey: public, MinimumRemaining: 3600}
	checkpoint := sha256.Sum256([]byte("signed checkpoint"))
	inventory := sha256.Sum256([]byte("protected versions"))
	proof := retentionProof{Bucket: "test-archive", Endpoint: "https://replica.example", Checkpoint: hex.EncodeToString(checkpoint[:]), Inventory: hex.EncodeToString(inventory[:]), Verified: now - 30, Expires: now + 300, RetainUntil: now + 3600}
	sign := func(t *testing.T, v retentionProof, domain string) []byte {
		t.Helper()
		data, err := json.Marshal(v)
		require.NoError(t, err)
		return append(ed25519.Sign(signer, append([]byte(domain), data...)), data...)
	}
	verify := func(b []byte) error {
		return policy.verify(b, proof.Bucket, proof.Endpoint, checkpoint, time.Unix(now, 0))
	}
	wire := sign(t, proof, receiptDomain)
	require.NoError(t, verify(wire))
	require.ErrorContains(t, policy.verify(wire, proof.Bucket, proof.Endpoint, checkpoint, time.Unix(now, 1)), "retention horizon")
	require.NoError(t, policy.verify(wire, proof.Bucket, proof.Endpoint, checkpoint, time.Unix(now-1, 999_999_999)))
	require.Error(t, verify(wire[:ed25519.SignatureSize]))
	require.Error(t, verify(sign(t, proof, "unrelated")))
	wire[0] ^= 1
	require.Error(t, verify(wire))
	other, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	otherPolicy := policy
	otherPolicy.PublicKey = other
	require.Error(t, otherPolicy.verify(sign(t, proof, receiptDomain), proof.Bucket, proof.Endpoint, checkpoint, time.Unix(now, 0)))
	for name, mutate := range map[string]func(*retentionProof){
		"wrong bucket":       func(p *retentionProof) { p.Bucket = "other" },
		"wrong endpoint":     func(p *retentionProof) { p.Endpoint = "https://primary.example" },
		"earlier checkpoint": func(p *retentionProof) { p.Checkpoint = p.Inventory },
		"missing inventory":  func(p *retentionProof) { p.Inventory = "" },
		"invalid inventory":  func(p *retentionProof) { p.Inventory = "not a digest" },
		"future proof":       func(p *retentionProof) { p.Verified = now + 1 },
		"expired":            func(p *retentionProof) { p.Expires = now },
		"valid too long":     func(p *retentionProof) { p.Expires = p.Verified + maxReceiptSeconds + 1 },
		"short retention":    func(p *retentionProof) { p.RetainUntil = now + 3599 },
		"expired retention":  func(p *retentionProof) { p.RetainUntil = now - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			changed := proof
			mutate(&changed)
			require.Error(t, verify(sign(t, changed, receiptDomain)))
		})
	}
}
