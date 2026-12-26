//go:build !darwin

package nativeevict

import (
	"context"
	"errors"
	"time"
)

func detachNative(context.Context, string, string, [32]byte, time.Time, bool) (string, error) {
	return "deferred", errors.New("native eviction requires local APFS with busy-file protection")
}

func redundantNativeProbe(string) bool { return false }
