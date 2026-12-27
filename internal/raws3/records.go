package raws3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"regexp"
)

const maxRecordBytes = 8 << 20

var snapshotRecord = regexp.MustCompile(`^snapshots/[0-9a-f]{32}$`)

// writeSnapshotRecord publishes immutable snapshot metadata using the same protection
// as source commits. Only random names are allowed, even for plaintext stores.
func (s *Store) writeSnapshotRecord(ctx context.Context, key string, value []byte) error {
	if !snapshotRecord.MatchString(key) || len(value) == 0 || len(value) > maxRecordBytes {
		return errors.New("invalid S3 snapshot key or size")
	}
	if err := s.checkMode(ctx, true); err != nil {
		return err
	}
	// The plaintext layout has no signature. Include a digest to detect
	// accidentally damaged inventories, just as for source manifests.
	if s.keys == nil {
		hash := sha256.Sum256(value)
		value = append(hash[:], value...)
	}
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	rows, err := s.listRows(ctx, snapshotPrefix)
	if err != nil {
		return err
	}
	for _, row := range rows.entries {
		if row.Key != key {
			continue
		}
		// An identical retry still succeeds at capacity.
		stored, err := s.readMetadata(ctx, row, int64(len(value)))
		if err != nil {
			return err
		}
		if !bytes.Equal(stored, value) {
			return errors.New("conflicting S3 snapshot")
		}
		return nil
	}
	_, err = s.writeMetadata(ctx, key, value, &rows.size)
	return err
}

func (s *Store) readSnapshotRecord(ctx context.Context, key string) ([]byte, error) {
	if !snapshotRecord.MatchString(key) {
		return nil, errors.New("invalid S3 snapshot key")
	}
	row, err := s.objects.Inspect(ctx, key)
	if err != nil {
		return nil, err
	}
	if s.keys != nil {
		return s.readMetadata(ctx, row, maxRecordBytes)
	}
	data, err := s.readMetadata(ctx, row, maxRecordBytes+sha256.Size)
	if err != nil {
		return nil, err
	}
	if len(data) <= sha256.Size {
		return nil, errors.New("truncated S3 snapshot")
	}
	payload := data[sha256.Size:]
	hash := sha256.Sum256(payload)
	if !bytes.Equal(hash[:], data[:sha256.Size]) {
		return nil, errors.New("damaged S3 snapshot")
	}
	return payload, nil
}

func (s *Store) listSnapshotRecords(ctx context.Context) ([]string, error) {
	rows, err := s.listRows(ctx, snapshotPrefix)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(rows.entries))
	for _, row := range rows.entries {
		if !snapshotRecord.MatchString(row.Key) {
			return nil, errors.New("invalid S3 snapshot key")
		}
		keys = append(keys, row.Key)
	}
	return keys, nil
}
