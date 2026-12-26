package raws3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/objectstore"
)

// Native publication and both archive layouts share one create-only marker at the bucket root. Readers
// check it without writing. Competing first writers must agree on its bytes
// before either can publish even a single payload.
const modeKey = s3layout.ModeKey

var errArchiveMode = errors.New("S3 archive mode or writer mismatch: check the bucket and AGENTSVIEW_S3_KEY_FILE")

// Bind the writer, the complete recipient set (including recovery), and the
// naming key without disclosing any of them at the bucket root.
func (s *Store) modeValue() []byte {
	if s.keys == nil {
		return []byte(Prefix + "\n")
	}
	config := fmt.Appendf(nil, "%s\x00%x", modeKey, s.keys.public)
	for _, recipient := range s.keys.recipients {
		config = fmt.Appendf(config, "\x00%s", recipient)
	}
	return []byte(EncryptedPrefix + "\n" + s.opaqueName(string(config)) + "\n")
}

func (s *Store) checkMode(ctx context.Context, writing bool) error {
	if writing && s.ReadOnly() {
		return errors.New("a reader key cannot publish an S3 archive")
	}
	want := s.modeValue()
	meta, err := s.mode.Inspect(ctx, modeKey)
	if errors.Is(err, objectstore.ErrNotFound) {
		return s.claimMode(ctx, want, writing)
	}
	if err != nil {
		return err
	}
	return s.matchMode(ctx, meta, want)
}

func (s *Store) matchMode(ctx context.Context, meta objectstore.Metadata, want []byte) error {
	if meta.Size != int64(len(want)) {
		return errArchiveMode
	}
	body, err := s.mode.OpenRange(ctx, modeKey, meta.Revision, 0, meta.Size)
	if err != nil {
		return err
	}
	got, err := io.ReadAll(io.LimitReader(body, meta.Size+1))
	if err = errors.Join(err, body.Close()); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return errArchiveMode
	}
	return nil
}

func (s *Store) claimMode(ctx context.Context, want []byte, writing bool) error {
	// Only legacy plaintext archives can legitimately predate the marker.
	// Never adopt encrypted objects after the marker has gone missing.
	for _, prefix := range []string{EncryptedPrefix, Prefix} {
		if prefix == Prefix && s.keys == nil {
			continue
		}
		page, err := s.mode.ListPage(ctx, prefix+"/", "", 1)
		if err != nil {
			return err
		}
		if len(page.Objects) != 0 || page.NextToken != "" {
			if prefix == EncryptedPrefix && s.keys != nil {
				// Another upload may have initialized the same archive since
				// our first inspection. Require its marker to match.
				meta, err := s.mode.Inspect(ctx, modeKey)
				if err != nil {
					return errors.Join(errArchiveMode, err)
				}
				return s.matchMode(ctx, meta, want)
			}
			return errArchiveMode
		}
	}
	if !writing {
		return nil
	}
	_, err := s.mode.Publish(ctx, modeKey, bytes.NewReader(want), int64(len(want)), sha256.Sum256(want))
	if errors.Is(err, objectstore.ErrExists) {
		return errArchiveMode
	}
	return err
}
