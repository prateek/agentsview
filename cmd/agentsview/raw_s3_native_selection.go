package main

import (
	"context"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/nativeevict"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/raws3"
)

type nativeCandidate = nativeevict.Candidate

func selectNativeFiles(ctx context.Context, appCfg config.Config, providers []string, deviceID string, revisions []raws3.Revision) ([]nativeCandidate, error) {
	selected, err := selectRawSyncBackfillProviders(appCfg, providers)
	if err != nil {
		return nil, err
	}
	sources := make([]parser.Provider, len(selected))
	for i, p := range selected {
		sources[i] = p.Provider
	}
	return nativeevict.Select(ctx, appCfg, sources, rawSyncCheckpointPath(appCfg.DataDir), deviceID, revisions)
}
