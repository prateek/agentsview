package raws3

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/objectstore"
	"go.kenn.io/kit/safefileio"
)

func (s *Store) binding() string {
	return fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s", s.endpoint, s.id.DeviceID, s.modeValue())))
}

// UseCatalogCache enables reuse of listed immutable commit bytes across
// processes. Call before first use. Independent recovery opens omit this.
func (s *Store) UseCatalogCache(dataDir string) {
	if filepath.IsAbs(dataDir) {
		s.catalogFile = filepath.Join(dataDir, "s3-catalog-"+s.binding()+".cache")
	}
}

// A listing, never the cache, decides membership. Revision is the same
// opaque validator that the object backend uses for conditional reads.
type catalogKey [sha256.Size]byte

func cacheKey(binding string, row objectstore.Metadata) catalogKey {
	if row.Revision == "" || strings.HasPrefix(row.Revision, "W/") {
		return catalogKey{}
	}
	return sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%d\x00%d", binding, row.Key, row.Revision, row.Size, row.LastModified.UnixNano()))
}

type catalogWires map[catalogKey][]byte

// Read the bounded cache as a sequence of independently checksummed records.
// Damaged local data is disposable. Even a hit goes through the original
// decryption, signature, manifest and ancestry checks.
func loadCatalog(ctx context.Context, name string) catalogWires {
	records := make(catalogWires)
	f, err := safefileio.OpenCurrentUserFile(name)
	if err != nil {
		return records
	}
	defer f.Close()
	if safefileio.ValidatePrivateCurrentUserFile(f) != nil {
		return records
	}
	reader := bufio.NewReader(f)
	var size catalogSize
	for ctx.Err() == nil {
		var key catalogKey
		var length [4]byte
		var sum [sha256.Size]byte
		if _, err := io.ReadFull(reader, key[:]); err != nil {
			break
		}
		if _, err := io.ReadFull(reader, length[:]); err != nil {
			break
		}
		n := int64(binary.BigEndian.Uint32(length[:]))
		if n > manifestLimit()+envelopeOverhead || size.add(n) != nil {
			break
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(reader, b); err != nil {
			break
		}
		if _, err := io.ReadFull(reader, sum[:]); err != nil {
			break
		}
		if catalogChecksum(key, b) == sum {
			records[key] = b
		}
	}
	return records
}

func catalogChecksum(key catalogKey, b []byte) [sha256.Size]byte {
	h := sha256.New()
	h.Write(key[:])
	h.Write(b)
	return [sha256.Size]byte(h.Sum(nil))
}

func (records catalogWires) save(ctx context.Context, name string) (err error) {
	f, err := atomicfile.Create(name, atomicfile.WithPrivate())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Abort()) }()
	w := bufio.NewWriter(f)
	for key, b := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		var n [4]byte
		binary.BigEndian.PutUint32(n[:], uint32(len(b)))
		sum := catalogChecksum(key, b)
		for _, p := range [][]byte{key[:], n[:], b, sum[:]} {
			if _, err := w.Write(p); err != nil {
				return err
			}
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Commit()
}
