//go:build !darwin

package nativeevict

import (
	"context"
	"errors"
	"os"
	"time"
)

func nativeCandidateReady(path string, size int64, before time.Time) bool {
	info, err := os.Lstat(path)
	if err != nil {
		return false
	}
	return info.Mode().IsRegular() && info.Size() == size && info.ModTime().Before(before)
}

func detachNative(context.Context, string, string, [32]byte, time.Time, removalCheck) (string, error) {
	return "deferred", errors.New("native eviction requires local APFS with busy-file protection")
}

func redundantNativeProbe(string) bool { return false }

type lineageStamp struct{}

func stampLineage(context.Context, string, bool) (lineageStamp, bool) { return lineageStamp{}, false }
