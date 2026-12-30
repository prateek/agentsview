package raws3

import (
	"context"
	"crypto/ed25519"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"

	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

// A checkpoint lives outside S3. A valid chain alone cannot tell a reader
// that a newer generation, or an entire source, disappeared from a listing.
const (
	checkpointDomain   = "agentsview-raw-checkpoint-v1\x00"
	maxCheckpointBytes = 16 << 20 // Covers one head per source at the catalog limit.
)

type checkpointHead struct {
	ID         string `json:"id"`
	Generation int64  `json:"generation"`
}

type archiveCheckpoint struct {
	Identity rawsync.AuthIdentity `json:"identity"`
	Heads    []checkpointHead     `json:"heads"`
}

// checkCheckpoint requires the complete, authenticated catalog. Manifest IDs
// bind their provider, source, root, parent and contents. Any later generation
// must retain the recorded head in its verified ancestry.
func (s *Store) checkCheckpoint(ctx context.Context, history []Revision) error {
	if s.checkpoint == "" {
		return nil
	}
	heads, _, err := s.readCheckpoint(ctx)
	if errors.Is(err, os.ErrNotExist) && s.keys != nil && len(s.keys.signer) != 0 && len(history) == 0 {
		// Bootstrap before the first remote commit so a lost response can
		// safely retry. Never learn an existing bucket's heads by default.
		return s.writeCheckpoint(ctx, nil, true)
	}
	if err != nil {
		return err
	}
	seen := make(map[checkpointHead]struct{}, len(history))
	for _, r := range history {
		seen[checkpointHead{r.ID, r.Generation}] = struct{}{}
	}
	for _, head := range heads {
		if _, ok := seen[head]; !ok {
			return errors.New("S3 history is missing a checkpointed generation")
		}
	}
	return nil
}

func (s *Store) readCheckpoint(ctx context.Context) ([]checkpointHead, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.keys == nil || len(s.keys.public) != ed25519.PublicKeySize {
		return nil, nil, errors.New("S3 checkpoints require archive keys")
	}
	f, err := safefileio.OpenCurrentUserFile(s.checkpoint)
	if err != nil {
		return nil, nil, fmt.Errorf("open S3 checkpoint: %w", err)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxCheckpointBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, nil, err
	}
	if len(b) <= ed25519.SignatureSize || len(b) > maxCheckpointBytes {
		return nil, nil, errors.New("invalid S3 checkpoint size")
	}
	payload := b[ed25519.SignatureSize:]
	if !ed25519.Verify(s.keys.public, append([]byte(checkpointDomain), payload...), b[:ed25519.SignatureSize]) {
		return nil, nil, errors.New("invalid S3 checkpoint signature")
	}
	var cp archiveCheckpoint
	if json.Unmarshal(payload, &cp) != nil || cp.Identity != s.id {
		return nil, nil, errors.New("invalid S3 checkpoint or wrong archive")
	}
	return cp.Heads, b, nil
}

// The single writer holds its commit lock through the check and replacement.
func (s *Store) advanceCheckpoint(ctx context.Context, history []Revision) error {
	if s.checkpoint == "" {
		return nil
	}
	if err := s.checkCheckpoint(ctx, history); err != nil {
		return err
	}
	return s.writeCheckpoint(ctx, history, false)
}

func (s *Store) writeCheckpoint(ctx context.Context, history []Revision, initial bool) error {
	if s.keys == nil || len(s.keys.signer) != ed25519.PrivateKeySize {
		return errors.New("S3 checkpoint requires a writer key")
	}
	cp := archiveCheckpoint{Identity: s.id}
	for _, r := range history {
		if r.Latest {
			cp.Heads = append(cp.Heads, checkpointHead{r.ID, r.Generation})
		}
	}
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	if len(data)+ed25519.SignatureSize > maxCheckpointBytes {
		return errors.New("S3 checkpoint exceeds size limit")
	}
	sig := ed25519.Sign(s.keys.signer, append([]byte(checkpointDomain), data...))
	if err := ctx.Err(); err != nil {
		return err
	}
	if initial {
		return atomicfile.WriteNew(s.checkpoint, append(sig, data...), atomicfile.WithPrivate())
	}
	return atomicfile.WriteFile(s.checkpoint, append(sig, data...), atomicfile.WithPrivate())
}
