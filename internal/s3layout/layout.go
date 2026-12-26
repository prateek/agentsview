// Package s3layout defines the bucket reservation shared by native and raw writers.
package s3layout

const (
	// ReservedPrefix covers both raw archive layouts and their mode marker.
	ReservedPrefix = "agentsview-raw-"
	ModeKey        = ReservedPrefix + "mode-v1"
)
