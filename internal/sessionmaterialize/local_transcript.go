package sessionmaterialize

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.kenn.io/agentsview/internal/capture"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

// LocalTranscript selects only the indexed original. Recovery fallbacks and
// linked projects can locate files the user never selected for publication.
func LocalTranscript(ctx context.Context, cfg config.Config, session *db.Session, indexedHash string) (string, []byte, error) {
	agent := parser.AgentType(session.Agent)
	host, id := parser.StripHostPrefix(session.ID)
	if host != "" || (session.Machine != "" && session.Machine != "local" && session.Machine != cfg.LocalSessionMachine()) || session.FilePath == nil || !filepath.IsAbs(*session.FilePath) ||
		session.SourceMissingAt != nil || session.DeletedAt != nil || session.IsTruncated || session.ParserMalformedLines != 0 ||
		session.ParentSessionID != nil || len(session.ParentSessionIDs) > 0 || session.ForkedFromSessionID != "" {
		return "", nil, errors.New("a complete standalone session with a local original is required")
	}
	name := *session.FilePath
	if !cfg.OwnsNativeTranscript(agent, name) {
		return "", nil, errors.New("session belongs to another machine")
	}
	var base, rel string
	for _, root := range ownedLocalRoots(cfg, session, agent) {
		candidate, err := filepath.Rel(root, name)
		if err != nil || !filepath.IsLocal(candidate) {
			continue
		}
		if base != "" && root != base {
			return "", nil, errors.New("ambiguous configured roots")
		}
		base, rel = root, candidate
	}
	if base == "" {
		return "", nil, errors.New("original is outside configured local roots")
	}
	key := filepath.ToSlash(rel)
	parts := strings.Split(key, "/")
	provider, ok := parser.S3ProviderFor(agent)
	if !ok || provider.S3SessionID(key) != id || !provider.S3Scanner().Keep(key, parts) {
		return "", nil, errors.New("unsupported native transcript path")
	}
	switch agent {
	case parser.AgentClaude:
		if len(parts) != 2 || !capture.ValidUUID(id) || parts[1] != id+".jsonl" {
			return "", nil, errors.New("unsupported native Claude transcript path")
		}
	case parser.AgentCodex:
		date, stamp, err := codexDate(key)
		if err != nil || stamp == "" || date != strings.Join(parts[:len(parts)-1], "/") || !strings.HasSuffix(key, ".jsonl") || !capture.ValidUUID(strings.TrimPrefix(id, "codex:")) {
			return "", nil, errors.New("expected a single dated, uncompressed Codex rollout")
		}
	default:
		return "", nil, errors.New("only native Claude and Codex sessions can be published")
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return "", nil, err
	}
	defer root.Close()
	data, err := readIndexedTranscript(ctx, root, rel, indexedHash)
	if err != nil {
		return "", nil, err
	}
	if agent == parser.AgentCodex {
		if _, err := root.Lstat(rel + ".zst"); !errors.Is(err, os.ErrNotExist) {
			return "", nil, errors.New("cannot publish duplicate compressed Codex rollouts")
		}
		if err := checkCodexPublication(ctx, key, data); err != nil {
			return "", nil, err
		}
		return key, data, nil
	}
	if _, err = root.Lstat(strings.TrimSuffix(rel, ".jsonl")); !errors.Is(err, os.ErrNotExist) {
		return "", nil, errors.New("cannot publish Claude sessions with companion directories")
	}
	if err = checkClaudePublication(ctx, data, id); err != nil {
		return "", nil, err
	}
	return key, data, nil
}

func readIndexedTranscript(ctx context.Context, root *os.Root, rel, hash string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for part := rel; part != "."; part = filepath.Dir(part) {
		info, err := root.Lstat(part)
		if err != nil {
			return nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || part == rel && !info.Mode().IsRegular() {
			return nil, errors.New("expected a regular transcript without symbolic links")
		}
	}
	file, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxSourceBytes {
		return nil, errSourceSize
	}
	data, err := readBounded(ctxio.Reader{Context: ctx, Reader: file}, maxSourceBytes, info.Size())
	if err != nil {
		return nil, err
	}
	now, err := root.Lstat(rel)
	if err != nil || !os.SameFile(info, now) || info.Size() != now.Size() || !info.ModTime().Equal(now.ModTime()) || fmt.Sprintf("%x", sha256.Sum256(data)) != hash {
		return nil, errors.New("source differs from indexed bytes, run source sync --rescan after the session ends")
	}
	if !bytes.HasSuffix(data, []byte("\n")) {
		return nil, errors.New("expected a newline-terminated transcript")
	}
	return data, nil
}

// Verify the selected bytes independently of the index. A single native
// session ID can describe multiple indexed conversations after a branch.
func checkClaudePublication(ctx context.Context, data []byte, id string) error {
	info, err := parser.InspectNativeTranscript(ctx, parser.AgentClaude, id+".jsonl", bytes.NewReader(data))
	if err != nil {
		return err
	}
	if !info.Standalone {
		return errors.New("expected a standalone Claude transcript with one session ID and one message chain")
	}
	return nil
}

// Codex materialization knows how to follow history pages. A single native
// object may be published only if it can stand on its own on the receiver.
func checkCodexPublication(ctx context.Context, key string, data []byte) error {
	page, err := inspectCodexPage(ctx, key, data)
	if err != nil {
		return err
	}
	if page.mode != "legacy" || page.base != nil || page.thread != page.rollout {
		return errors.New("paged Codex history requires multiple files")
	}
	info, err := parser.InspectNativeTranscript(ctx, parser.AgentCodex, key, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if !info.Standalone {
		return errors.New("only standalone Codex sessions can be published")
	}
	return nil
}
