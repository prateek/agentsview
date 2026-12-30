package raws3

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"filippo.io/age"
	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/objectstore"
	"go.kenn.io/kit/objectstore/local"
)

func TestArchiveModeFirstWriter(t *testing.T) {
	t.Parallel()
	for name, encrypted := range map[string]bool{"plaintext": false, "encrypted": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			bucket, err := local.New(t.TempDir())
			require.NoError(t, err)
			public, signing, err := ed25519.GenerateKey(nil)
			require.NoError(t, err)
			plain := &Store{mode: bucket}
			protected := &Store{mode: bucket, keys: &archiveKeys{public: public, signer: signing}}
			reader := &Store{mode: bucket, keys: &archiveKeys{public: public}}
			winner, loser := plain, protected
			if encrypted {
				winner, loser = protected, plain
			}

			require.NoError(t, plain.checkMode(ctx, false))
			require.NoError(t, reader.checkMode(ctx, false))
			require.Error(t, reader.checkMode(ctx, true))
			_, err = bucket.Inspect(ctx, modeKey)
			require.ErrorIs(t, err, objectstore.ErrNotFound)

			require.NoError(t, winner.checkMode(ctx, true))
			require.ErrorIs(t, loser.checkMode(ctx, false), errArchiveMode)
			require.ErrorIs(t, loser.checkMode(ctx, true), errArchiveMode)
			require.NoError(t, winner.checkMode(ctx, true))
			if encrypted {
				require.NoError(t, reader.checkMode(ctx, false))
				other, _, err := ed25519.GenerateKey(nil)
				require.NoError(t, err)
				reader.keys.public = other
				require.ErrorIs(t, reader.checkMode(ctx, false), errArchiveMode)
			}
		})
	}
}

func TestArchiveModeRejectsLegacyNativeBucket(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	bucket, err := local.New(t.TempDir())
	require.NoError(t, err)

	// These exact bytes and key were written by the retired native uploader.
	data := []byte("agentsview-native-v1\n")
	_, err = bucket.Publish(ctx, "agentsview-raw-mode-v1", bytes.NewReader(data), int64(len(data)), sha256.Sum256(data))
	require.NoError(t, err)
	public, signing, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	plain := &Store{mode: bucket}
	encrypted := &Store{mode: bucket, keys: &archiveKeys{public: public, signer: signing}}
	for _, store := range []*Store{plain, encrypted} {
		require.ErrorIs(t, store.checkMode(ctx, false), errArchiveMode)
		require.ErrorIs(t, store.checkMode(ctx, true), errArchiveMode)
	}
}

func TestArchiveModeMissingMarker(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	bucket, err := local.New(t.TempDir())
	require.NoError(t, err)
	plain := &Store{mode: bucket}
	public, signing, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	protected := &Store{mode: bucket, keys: &archiveKeys{public: public, signer: signing}}

	put := func(key string) {
		t.Helper()
		data := []byte("synthetic")
		_, err := bucket.Publish(ctx, key, bytes.NewReader(data), int64(len(data)), sha256.Sum256(data))
		require.NoError(t, err)
	}
	put(Prefix + "/objects/legacy")
	require.NoError(t, plain.checkMode(ctx, false))
	require.ErrorIs(t, protected.checkMode(ctx, true), errArchiveMode)
	require.NoError(t, plain.checkMode(ctx, true))

	require.NoError(t, bucket.Delete(ctx, modeKey, ""))
	require.NoError(t, bucket.Delete(ctx, Prefix+"/objects/legacy", ""))
	put(EncryptedPrefix + "/objects/orphan")
	require.ErrorIs(t, plain.checkMode(ctx, true), errArchiveMode)
	require.ErrorIs(t, protected.checkMode(ctx, false), errArchiveMode)
	_, err = bucket.Inspect(ctx, modeKey)
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, plain.checkMode(cancelled, true), context.Canceled)
}

func TestArchiveModeConcurrentClaim(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	bucket, err := local.New(t.TempDir())
	require.NoError(t, err)
	public, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	protected := &Store{mode: bucket, keys: &archiveKeys{public: public, signer: signer}}
	plain := &Store{mode: bucket}
	// Both callers saw a missing marker. The encrypted writer wins the PUT
	// while the plaintext writer is listing the empty bucket.
	require.NoError(t, protected.checkMode(ctx, true))
	require.ErrorIs(t, plain.claimMode(ctx, []byte(Prefix+"\n"), true), errArchiveMode)
	require.NoError(t, protected.checkMode(ctx, false))

	// A second upload by the winning writer observes the new content
	// between its initial missing-marker response and its first list.
	payload := []byte("synthetic")
	_, err = bucket.Publish(ctx, EncryptedPrefix+"/objects/first", bytes.NewReader(payload), int64(len(payload)), sha256.Sum256(payload))
	require.NoError(t, err)
	require.NoError(t, protected.claimMode(ctx, protected.modeValue(), true))
}

func TestArchiveModeRejectsRecoveryDrift(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	keysDir := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, GenerateKeys(ctx, keysDir))
	bucket, err := local.New(t.TempDir())
	require.NoError(t, err)
	keys, err := readKeys(ctx, filepath.Join(keysDir, "writer.json"))
	require.NoError(t, err)
	writer := &Store{mode: bucket, keys: keys}
	require.NoError(t, writer.checkMode(ctx, true))
	for _, file := range []string{"reader.json", "recovery.json"} {
		readerKeys, err := readKeys(ctx, filepath.Join(keysDir, file))
		require.NoError(t, err)
		reader := &Store{mode: bucket, keys: readerKeys}
		require.NoError(t, reader.checkMode(ctx, false))
	}
	keys.names[0] ^= 1
	require.ErrorIs(t, writer.checkMode(ctx, true), errArchiveMode)
	keys.names[0] ^= 1
	newIdentity, err := age.GenerateHybridIdentity()
	require.NoError(t, err)
	keys.recipients[2] = newIdentity.Recipient()
	require.ErrorIs(t, writer.checkMode(ctx, true), errArchiveMode)
}
