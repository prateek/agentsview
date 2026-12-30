package raws3

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"filippo.io/age"
	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore"
)

// Allow the age header, the metadata signature and per-chunk overhead on
// objects up to MaxObjectBytes. Apply the original limit after decryption.
const envelopeOverhead = 256 << 10

func (s *Store) opaqueName(name string) string {
	mac := hmac.New(sha256.New, s.keys.names)
	fmt.Fprintf(mac, "%s\x00%s\x00%s", EncryptedPrefix, s.id.DeviceID, name)
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Store) objectKey(digest string) string {
	if s.keys != nil {
		digest = s.opaqueName("objects/" + digest)
	}
	return "objects/" + digest
}

func (s *Store) commitPrefix(m rawsync.Manifest) string {
	prefix := sourcePrefix(m)
	if s.keys != nil {
		prefix = "commits/" + s.opaqueName(prefix) + "/"
	}
	return prefix
}

func (s *Store) commitKey(m rawsync.Manifest, n int64) string {
	return fmt.Sprintf("%s%020d", s.commitPrefix(m), n)
}

func (s *Store) uploadEncrypted(ctx context.Context, ref rawsync.ObjectRef, src io.Reader) error {
	// Publish can rewind for conditional retries. Spool ciphertext only.
	f, err := os.CreateTemp("", "agentsview-age-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	plain, cipher := sha256.New(), sha256.New()
	tracked := &io.LimitedReader{R: ctxio.Reader{Context: ctx, Reader: src}, N: ref.Length}
	encrypted, err := age.EncryptReader(io.TeeReader(tracked, plain), s.keys.recipients...)
	if err != nil {
		return err
	}
	size, err := io.Copy(io.MultiWriter(f, cipher), encrypted)
	if err != nil {
		return err
	}
	if tracked.N != 0 || hex.EncodeToString(plain.Sum(nil)) != ref.SHA256 || size > ref.Length+envelopeOverhead {
		return objectstore.ErrChecksumMismatch
	}
	_, err = s.objects.Publish(ctx, s.objectKey(ref.SHA256), f, size, [32]byte(cipher.Sum(nil)))
	if err != nil {
		// Randomized encryption gives a later retry different wire bytes.
		// Only accept the extant object after a full authenticated read.
		if _, verifyErr := s.CopyObject(ctx, s.id.TenantID, ref, io.Discard); verifyErr != nil {
			return errors.Join(err, verifyErr)
		}
	}
	return nil
}

func (s *Store) decrypt(src io.Reader) (io.Reader, error) {
	if s.keys == nil {
		return src, nil
	}
	reader, err := age.Decrypt(src, s.keys.identity)
	if err != nil {
		return nil, errors.New("raw S3 decryption failed")
	}
	return reader, nil
}

// Each signature covers the version, bucket and exact slot, preventing
// substitution across locations even by someone with the public recipients.
func (s *Store) signedMessage(key string, data []byte) []byte {
	return append([]byte(EncryptedPrefix+"\x00"+s.id.DeviceID+"\x00"+key+"\x00"), data...)
}

func (s *Store) sealMetadata(key string, data []byte) ([]byte, error) {
	if s.keys == nil {
		return data, nil
	}
	if s.ReadOnly() {
		return nil, errors.New("raw S3 writer key required")
	}
	sig := ed25519.Sign(s.keys.signer, s.signedMessage(key, data))
	reader, err := age.EncryptReader(io.MultiReader(bytes.NewReader(sig), bytes.NewReader(data)), s.keys.recipients...)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

func (s *Store) openMetadata(key string, src io.Reader, maxBytes int64) ([]byte, error) {
	reader, err := s.decrypt(src)
	if err != nil {
		return nil, err
	}
	if s.keys == nil {
		return io.ReadAll(io.LimitReader(reader, maxBytes+1))
	}
	var sig [ed25519.SignatureSize]byte
	if _, err := io.ReadFull(reader, sig[:]); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes || !ed25519.Verify(s.keys.public, s.signedMessage(key, data), sig[:]) {
		return nil, errors.New("invalid raw S3 writer signature or metadata size")
	}
	return data, nil
}

func (s *Store) readMetadata(ctx context.Context, m objectstore.Metadata, maxBytes int64) ([]byte, error) {
	return s.readWire(ctx, m, maxBytes, nil)
}

func (s *Store) readWire(ctx context.Context, m objectstore.Metadata, maxBytes int64, capture *bytes.Buffer) ([]byte, error) {
	limit := maxBytes
	if s.keys != nil {
		limit += envelopeOverhead
	}
	if m.Size <= 0 || m.Size > limit {
		return nil, errors.New("invalid raw S3 metadata size")
	}
	body, err := s.objects.OpenRange(ctx, m.Key, m.Revision, 0, m.Size)
	if err != nil {
		return nil, err
	}
	wire := &io.LimitedReader{R: body, N: m.Size + 1}
	var reader io.Reader = wire
	if capture != nil {
		capture.Grow(int(m.Size))
		reader = io.TeeReader(wire, capture)
	}
	data, err := s.openMetadata(m.Key, reader, maxBytes)
	if err = errors.Join(err, body.Close()); err != nil {
		return nil, err
	}
	if wire.N != 1 || int64(len(data)) > maxBytes {
		return nil, errors.New("raw S3 metadata length mismatch")
	}
	return data, nil
}

func (s *Store) writeMetadata(ctx context.Context, key string, data []byte, size *catalogSize) (objectstore.Metadata, error) {
	wire, err := s.sealMetadata(key, data)
	if err != nil {
		return objectstore.Metadata{}, err
	}
	// Count the actual encoded record, including age and signature overhead.
	if err := size.add(int64(len(wire))); err != nil {
		return objectstore.Metadata{}, err
	}
	receipt, err := s.objects.Publish(ctx, key, bytes.NewReader(wire), int64(len(wire)), sha256.Sum256(wire))
	if err != nil && s.keys != nil {
		m, inspectErr := s.objects.Inspect(ctx, key)
		if inspectErr == nil {
			stored, readErr := s.readMetadata(ctx, m, int64(len(data)))
			if readErr == nil && bytes.Equal(stored, data) {
				return m, nil
			}
		}
	}
	return receipt.Object, err
}
