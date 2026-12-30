package raws3

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"filippo.io/age"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

const EncryptedPrefix = "agentsview-raw-encrypted-v1"

type archiveKeys struct {
	identity   age.Identity
	recipients []age.Recipient
	public     ed25519.PublicKey
	signer     ed25519.PrivateKey
	names      []byte
}

type keyFile struct {
	Format      string   `json:"format"`
	Identity    string   `json:"identity"`
	Recipients  []string `json:"recipients"`
	VerifyKey   []byte   `json:"verify_key"`
	SigningSeed []byte   `json:"signing_seed,omitempty"`
	Names       []byte   `json:"names"`
}

// GenerateKeys creates a single writer, a reader and an offline recovery
// reader. Each has its own age identity. Only the writer gets a signing seed.
// The writer also decrypts because a commit verifies every referenced object.
func GenerateKeys(ctx context.Context, dir string) error {
	return publishDirectory(ctx, dir, func(stage string) error {
		return writeKeys(ctx, stage, safefileio.CreatePrivateFile)
	})
}

func writeKeys(ctx context.Context, dir string, create func(string) (*os.File, error)) error {
	public, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	cfg := keyFile{Format: EncryptedPrefix, VerifyKey: public, Names: make([]byte, sha256.Size)}
	rand.Read(cfg.Names)
	files := [...]string{"writer.json", "reader.json", "recovery.json"}
	identities := make([]string, len(files))
	for i := range files {
		identity, err := age.GenerateHybridIdentity()
		if err != nil {
			return err
		}
		identities[i] = identity.String()
		cfg.Recipients = append(cfg.Recipients, identity.Recipient().String())
	}
	// Keep the sender credential last even inside private staging.
	for i, name := range slices.Backward(files[:]) {
		if err := ctx.Err(); err != nil {
			return err
		}
		cfg.Identity = identities[i]
		cfg.SigningSeed = nil
		if i == 0 {
			cfg.SigningSeed = signer.Seed()
		}
		data, err := json.Marshal(cfg)
		if err != nil {
			return err
		}
		f, err := create(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		_, err = f.Write(data)
		if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
	}
	return atomicfile.SyncDir(dir)
}

var errInvalidKey = errors.New("invalid raw S3 key file")

func readKeys(ctx context.Context, path string) (*archiveKeys, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := safefileio.OpenCurrentUserFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	const maxKeyBytes = 16 << 10
	if err := safefileio.ValidatePrivateCurrentUserFile(f); err != nil {
		return nil, errors.New("raw S3 key file must be a private regular file (chmod 600)")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxKeyBytes+1))
	if err != nil {
		return nil, err
	}
	var cfg keyFile
	if len(data) > maxKeyBytes || json.Unmarshal(data, &cfg, json.RejectUnknownMembers(true)) != nil ||
		cfg.Format != EncryptedPrefix || len(cfg.Names) != sha256.Size || len(cfg.VerifyKey) != ed25519.PublicKeySize ||
		len(cfg.Recipients) != 3 {
		return nil, errInvalidKey
	}
	keys := &archiveKeys{public: cfg.VerifyKey, names: cfg.Names}
	if id, err := age.ParseHybridIdentity(cfg.Identity); err == nil && id.String() == cfg.Identity {
		keys.identity = id
		keys.recipients, err = parseRecipients(cfg, id.Recipient().String(), age.ParseHybridRecipient)
		if err != nil {
			return nil, err
		}
	} else {
		// Existing archives bind the exact recipient set in the bucket marker.
		// Keep legacy writers and readers usable without mixing key types.
		id, err := age.ParseX25519Identity(cfg.Identity)
		if err != nil || id.String() != cfg.Identity {
			return nil, errInvalidKey
		}
		keys.identity = id
		keys.recipients, err = parseRecipients(cfg, id.Recipient().String(), age.ParseX25519Recipient) //nolint:staticcheck // SA1019: legacy X25519 archives only.
		if err != nil {
			return nil, err
		}
	}
	if len(cfg.SigningSeed) > 0 {
		if len(cfg.SigningSeed) != ed25519.SeedSize {
			return nil, errInvalidKey
		}
		keys.signer = ed25519.NewKeyFromSeed(cfg.SigningSeed)
		if !bytes.Equal(keys.signer[ed25519.SeedSize:], keys.public) {
			return nil, errInvalidKey
		}
	}
	return keys, nil
}

type archiveRecipient interface {
	age.Recipient
	fmt.Stringer
}

func parseRecipients[R archiveRecipient](cfg keyFile, self string, parse func(string) (R, error)) ([]age.Recipient, error) {
	seen := make(map[string]bool)
	recipients := make([]age.Recipient, 0, len(cfg.Recipients))
	for _, name := range cfg.Recipients {
		rec, err := parse(name)
		if err != nil || seen[name] || rec.String() != name {
			return nil, errInvalidKey
		}
		seen[name] = true
		recipients = append(recipients, rec)
	}
	if !seen[self] || (self == cfg.Recipients[0]) != (len(cfg.SigningSeed) > 0) {
		return nil, errInvalidKey
	}
	return recipients, nil
}

// ReadOnly reports whether this store refuses publication.
func (s *Store) ReadOnly() bool { return s.readOnly || (s.keys != nil && s.keys.signer == nil) }
