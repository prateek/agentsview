package parser

import (
	"context"
	"errors"
	"os"
)

// NativeEvictionDependency identifies forks even when a missing ancestor
// left no companion in the provider's capture plan. Check every source, as
// an unreadable child may also hide a dependency on another candidate.
func NativeEvictionDependency(ctx context.Context, agent AgentType, path string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	switch agent {
	case AgentCodex:
		parent, err := readCodexReplayParentID(ctx, path)
		return parent != "", err
	case AgentClaude:
		f, err := os.Open(path)
		if err != nil {
			return false, err
		}
		defer f.Close()
		lines := newLineReaderContext(ctx, f, maxLineSize)
		defer releaseLineReader(lines)
		head, _, err := claudeSniffHeadLines(ctx, lines)
		if err != nil {
			return false, err
		}
		if lines.Err() != nil || lines.SkippedLines() > 0 {
			return false, errors.New("incomplete Claude lineage scan")
		}
		return head.rootIsBG || claudeRecordedForkParent(path, head) != "", nil
	default:
		return false, errors.New("unsupported native retention provider")
	}
}
