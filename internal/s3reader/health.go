package s3reader

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
)

// Report counts sources. A catalog or connection failure is a reader failure
// even when no source was attempted. LastVerifiedAt tracks the latest catalog
// accepted by the local continuity checks, independently of parsing.
type Report struct {
	Machine              string    `json:"machine"`
	Status               string    `json:"status"`
	AttemptedAt          time.Time `json:"attempted_at,omitzero"`
	LastVerifiedAt       time.Time `json:"last_verified_at,omitzero"`
	FailureStage         string    `json:"failure_stage,omitempty"`
	FailureClass         string    `json:"failure_class,omitempty"`
	Sources              int       `json:"sources"`
	Indexed              int       `json:"indexed"`
	Unchanged            int       `json:"unchanged"`
	Unsupported          int       `json:"unsupported"`
	UnsupportedProviders []string  `json:"unsupported_providers,omitempty"`
	Failed               int       `json:"failed"`
}

// Warning is safe for scheduler logs. Provider errors can contain endpoints,
// object names and transcript data.
func (r Report) Warning() string {
	switch r.Status {
	case "failed", "partial":
		return fmt.Sprintf("S3 reader %q %s at %s (%s)", r.Machine, r.Status, r.FailureStage, r.FailureClass)
	default:
		return ""
	}
}

func (r Report) failure(stage string, err error) (Report, error) {
	r.Status = "failed"
	if r.Indexed+r.Unchanged > 0 {
		r.Status = "partial"
	}
	r.FailureStage = stage
	r.FailureClass = failureClass(err)
	return r, err
}

func failureClass(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, db.ErrArchiveSourceConflict):
		return "conflict"
	case errors.Is(err, errCredentials):
		return "missing_credentials"
	}
	if response, ok := errors.AsType[interface {
		error
		HTTPStatusCode() int
	}](err); ok {
		code := response.HTTPStatusCode()
		switch {
		case code == http.StatusForbidden || code == http.StatusUnauthorized:
			return "access_denied"
		case code == http.StatusTooManyRequests:
			return "throttled"
		case code >= 500:
			return "storage_unavailable"
		}
	}
	return "error"
}

// Only the scheduling cursor and last outcome live in sync state. Losing this
// record during a rebuild cannot relax any of the archive's rollback checks.
type refreshState struct {
	Report      Report `json:"report"`
	ResumeAfter string `json:"resume_after,omitempty"`
}

const statePrefix = "s3_reader_health:"

func readState(ctx context.Context, database *db.DB, name string) (refreshState, error) {
	raw, err := database.GetSyncState(ctx, statePrefix+name)
	if err != nil {
		return refreshState{}, err
	}
	var state refreshState
	if raw == "" {
		state.Report = Report{Machine: name, Status: "never"}
	} else if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return refreshState{}, fmt.Errorf("reading S3 reader status for %q: %w", name, err)
	}
	return state, nil
}

func (s refreshState) save(ctx context.Context, database *db.DB) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return database.SetSyncState(ctx, statePrefix+s.Report.Machine, string(data))
}

// Health reads the outcome of each configured reader without contacting storage.
func Health(ctx context.Context, cfg config.Config, database *db.DB) ([]Report, error) {
	reports := make([]Report, 0, len(cfg.S3Readers))
	for _, s := range cfg.S3Readers {
		state, err := readState(ctx, database, s.Name)
		if err != nil {
			return nil, err
		}
		reports = append(reports, state.Report)
	}
	return reports, nil
}
