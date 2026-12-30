package main

import (
	"context"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/nativeevict"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawselection"
)

type nativeCandidate = nativeevict.Candidate

func selectNativeFiles(ctx context.Context, appCfg config.Config, providers []string, selector *nativeevict.Selector, target string) ([]nativeCandidate, error) {
	selected, err := rawselection.Backfill(ctx, appCfg, providers)
	if err != nil {
		return nil, err
	}
	sources := make([]parser.Provider, len(selected))
	for i, p := range selected {
		sources[i] = p.Provider
	}
	return selector.Select(ctx, appCfg, sources, target)
}
