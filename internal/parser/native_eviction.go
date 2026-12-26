package parser

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

var nativeUUID = regexp.MustCompile("^" + codexUUIDPattern + "$")

// NativeEvictionInfo records both sides of a dependency. Even a file that
// cannot itself be evicted may name a parent outside its raw capture plan.
type NativeEvictionInfo struct {
	SessionID  string
	RootUUID   string
	RelatedIDs map[string]bool
	Standalone bool
}

func (n *NativeEvictionInfo) reference(id string) {
	id = strings.TrimSpace(id)
	if nativeUUID.MatchString(id) && id != n.SessionID {
		if n.RelatedIDs == nil {
			n.RelatedIDs = make(map[string]bool)
		}
		n.RelatedIDs[strings.ToLower(strings.Clone(id))] = true
		n.Standalone = false
	}
}

// InspectNativeEviction scans every record. The normal parsers intentionally
// tolerate missing identity and incomplete lineage when indexing old files.
// Removing an original requires positive evidence of a standalone session.
func InspectNativeEviction(ctx context.Context, agent AgentType, path string) (NativeEvictionInfo, error) {
	var n NativeEvictionInfo
	if err := ctx.Err(); err != nil {
		return n, err
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		return n, errors.New("native source is not a regular file")
	}
	f, err := openCodexRolloutLines(path) // Also handles plain JSONL.
	if err != nil {
		return n, err
	}
	defer f.Close()
	return InspectNativeTranscript(ctx, agent, path, f)
}

// InspectNativeTranscript checks the exact bytes selected by a caller for
// publication or local deletion. It never follows a path from the transcript.
func InspectNativeTranscript(ctx context.Context, agent AgentType, path string, r io.Reader) (NativeEvictionInfo, error) {
	var n NativeEvictionInfo
	switch agent {
	case AgentCodex:
		key := CodexSessionUUIDFromPath(path)
		n.SessionID = CodexThreadIDFromSessionKey(key)
		stamp := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "rollout-"), "-"+key+".jsonl")
		_, err := time.Parse("2006-01-02T15-04-05", stamp)
		n.Standalone = err == nil && key != "" && n.SessionID == key
	case AgentClaude:
		n.SessionID = strings.TrimSuffix(filepath.Base(path), ".jsonl")
		n.Standalone = nativeUUID.MatchString(n.SessionID)
	default:
		return n, errors.New("unsupported native retention provider")
	}

	lines := newLineReaderContext(ctx, r, maxLineSize)
	defer releaseLineReader(lines)
	identified := false
	var chain nativeClaudeChain
	for index := 0; ; index++ {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		line, ok := lines.nextBytes()
		if !ok {
			break
		}
		if !jsontext.Value(line).IsValid() {
			// The indexer accepts duplicate keys. A different interpretation
			// of the same JSON could hide a dependency on another file.
			if gjson.ValidBytes(line) {
				return n, errors.New("ambiguous native session metadata")
			}
			n.Standalone = false
			continue
		}
		kind := gjson.GetBytes(line, "type").Str
		if kind == "" || !lines.terminated {
			n.Standalone = false
		}
		if agent == AgentCodex {
			if kind == codexTypeSessionMeta {
				n.codexMetadata(gjson.GetBytes(line, "payload"))
				if index != 0 {
					n.Standalone = false
				}
				identified = true
			}
		} else if n.claudeRecord(gjson.ParseBytes(line), &chain) {
			identified = true
		}
	}
	if lines.Err() != nil || lines.SkippedLines() > 0 {
		return n, errors.New("incomplete native lineage scan")
	}
	n.Standalone = n.Standalone && identified
	return n, ctx.Err()
}

func (n *NativeEvictionInfo) codexMetadata(payload gjson.Result) {
	id := payload.Get("id").Str
	n.reference(id)
	n.reference(payload.Get("session_id").Str)
	n.reference(payload.Get("history_base.thread_id").Str)
	n.reference(payload.Get("forked_from_id").Str)
	n.reference(payload.Get("parent_thread_id").Str)
	n.reference(codexSubagentParentThreadID(payload))
	mode := payload.Get("history_mode")
	if id != n.SessionID || codexIsSubagent(payload) || payload.Get("source").IsObject() ||
		mode.Exists() && mode.Str != "legacy" || payload.Get("history_base").Exists() ||
		payload.Get("forked_from_id").Exists() || payload.Get("forked_from_ordinal_exclusive").Exists() ||
		payload.Get("parent_thread_id").Exists() || payload.Get("session_id").Exists() && payload.Get("session_id").Str != id {
		n.Standalone = false
	}
}

// Rewinds and branches can put multiple indexed conversations into a
// single JSONL. Accept only one unbroken chain of native message IDs.
type nativeClaudeChain struct {
	last string
	seen map[string]bool
}

func (n *NativeEvictionInfo) claudeRecord(record gjson.Result, chain *nativeClaudeChain) bool {
	sid := record.Get("sessionId").Str
	n.reference(sid)
	n.reference(record.Get("forkedFrom.sessionId").Str)
	kind := record.Get("type").Str
	if kind == "derived-from" {
		record.Get("sessions").ForEach(func(_, session gjson.Result) bool {
			n.reference(session.Get("id").Str)
			return true
		})
		n.Standalone = false
	}
	if sid != "" && sid != n.SessionID || record.Get("isSidechain").Bool() || record.Get("agentId").Str != "" ||
		record.Get("sessionKind").Str == "bg" || record.Get("forkedFrom").Exists() {
		n.Standalone = false
	}
	id := record.Get("uuid").Str
	if id != "" {
		if chain.seen == nil {
			chain.seen = make(map[string]bool)
			n.RootUUID = strings.ToLower(strings.Clone(id))
		}
		parent := record.Get("parentUuid")
		if !nativeUUID.MatchString(id) || chain.seen[id] || parent.Str != chain.last ||
			chain.last == "" && parent.Type != gjson.Null {
			n.Standalone = false
		}
		chain.last = strings.Clone(id)
		chain.seen[chain.last] = true
	}
	if kind != "user" && kind != "assistant" {
		return false
	}
	if sid != n.SessionID || !nativeUUID.MatchString(id) || record.Get("message.role").Str != kind ||
		record.Get("message.content").Type == gjson.Null {
		n.Standalone = false
	}
	return true
}
