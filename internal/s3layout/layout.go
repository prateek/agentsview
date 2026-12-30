// Package s3layout defines the bucket marker used by raw archives and legacy native uploads.
package s3layout

const (
	// ReservedPrefix covers both raw archive layouts and their mode marker.
	ReservedPrefix = "agentsview-raw-"
	ModeKey        = ReservedPrefix + "mode-v1"
)
