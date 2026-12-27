package rawcapture

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"time"

	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
)

// CapturedFiles reads captured objects from their rooted source descriptors.
// An acknowledged append prefix may have left the local spool. Policy checks
// must still work offline and must never inspect a different set of bytes.
type CapturedFiles struct {
	capturer *Capturer
	sections map[rawsync.ObjectRef]capturedSection
}

type capturedSection struct {
	entry  *observedCaptureEntry
	offset int64
}

func (c *Capturer) authorize(ctx context.Context, identity rawcheckpoint.SourceIdentity, id string, at time.Time, entries []rawcheckpoint.CapturedEntry, observed []observedCaptureEntry) error {
	files := &CapturedFiles{capturer: c, sections: make(map[rawsync.ObjectRef]capturedSection)}
	for i, entry := range entries {
		var offset int64
		for _, ref := range entry.Objects {
			files.sections[ref] = capturedSection{entry: &observed[i], offset: offset}
			offset += ref.Length
		}
	}
	return c.Authorize(ctx, captureManifest(identity, id, at, entries), files)
}

func (f *CapturedFiles) CopyObject(ctx context.Context, _ string, ref rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	section, ok := f.sections[ref]
	if !ok {
		return rawsync.ObjectInfo{}, ErrSourceChanged
	}
	file, err := f.capturer.openObservedFile(*section.entry)
	if err != nil {
		return rawsync.ObjectInfo{}, err
	}
	defer file.Close()
	return CopyVerifiedObject(ctx, ref, io.NewSectionReader(file, section.offset, ref.Length), dst)
}

// CopyVerifiedObject rejects changes to either captured inputs or queued objects.
func CopyVerifiedObject(ctx context.Context, ref rawsync.ObjectRef, src io.Reader, dst io.Writer) (rawsync.ObjectInfo, error) {
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), ctxio.Reader{Context: ctx, Reader: io.LimitReader(src, ref.Length+1)})
	if err != nil {
		return rawsync.ObjectInfo{}, err
	}
	if n != ref.Length || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return rawsync.ObjectInfo{}, ErrSourceChanged
	}
	return rawsync.ObjectInfo{Ref: ref}, nil
}

func rejectPolicy(ctx context.Context, source rawcheckpoint.SourceIdentity, err error) (Result, error) {
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	if errors.Is(err, ErrSourceChanged) {
		return Result{}, ErrSourceChanged
	}
	log.Printf("raw capture rejected %s source: local privacy policy denied or could not verify every member", source.Provider)
	return Result{Status: StatusRejected, Source: source, RejectedBecause: rawcheckpoint.RejectPolicy}, nil
}
