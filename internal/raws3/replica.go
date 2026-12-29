package raws3

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"slices"
)

// Endpoint returns the canonical endpoint used to open this archive.
func (s *Store) Endpoint() string { return s.endpoint }

// CheckReplica validates the entire second catalog, as required by a cold
// restore. The caller still reopens both selected chains before each removal.
func (s *Store) CheckReplica(ctx context.Context, replica *Store) error {
	if replica == nil {
		return errors.New("independent replica required for native removal")
	}
	if !s.ReadOnly() || !replica.ReadOnly() || s.endpoint == replica.endpoint {
		return errors.New("native removal requires read-only verification at two different endpoints")
	}
	if s.id != replica.id || !bytes.Equal(s.modeValue(), replica.modeValue()) {
		return errors.New("replica must preserve the archive bucket and mode")
	}
	if s.keys == nil || s.checkpoint == "" || s.checkpoint != replica.checkpoint {
		return errors.New("native removal requires encryption and a shared signed checkpoint")
	}
	if _, err := replica.Catalog(ctx); err != nil {
		return errors.Join(ctx.Err(), errors.New("cannot verify replica catalog and checkpoint"))
	}
	return nil
}

// CheckRemovalMode requires an existing marker even if a previously populated
// archive has become empty since its reader was opened.
func (s *Store) CheckRemovalMode(ctx context.Context) error {
	meta, err := s.mode.Inspect(ctx, modeKey)
	if err != nil {
		return err
	}
	return s.matchMode(ctx, meta, s.modeValue())
}

// ProtectionCheckpoint binds an independent verifier's receipt to the exact
// signed bytes checked here. An ancestor pin suffices for browsing, but not
// for removing an original.
func (s *Store) ProtectionCheckpoint(ctx context.Context, rev Revision, public []byte) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if s.keys == nil || !s.ReadOnly() || s.checkpoint == "" {
		return zero, errors.New("native removal requires an encrypted reader and a signed checkpoint")
	}
	if len(public) != ed25519.PublicKeySize || bytes.Equal(public, s.keys.public) {
		return zero, errors.New("protection requires a verifier key distinct from the archive writer")
	}
	heads, signed, err := s.readCheckpoint(ctx)
	if err != nil {
		return zero, errors.Join(ctx.Err(), errors.New("cannot verify signed checkpoint"))
	}
	if !rev.Latest || rev.ID == "" || rev.Generation < 1 || !slices.Contains(heads, checkpointHead{rev.ID, rev.Generation}) {
		return zero, errors.New("signed checkpoint does not pin this current revision")
	}
	return sha256.Sum256(signed), nil
}
