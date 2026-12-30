package s3protect

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

const statusName = "status.json"

type Result struct {
	Healthy     bool   `json:"healthy"`
	Stage       string `json:"stage"`
	Record      string `json:"record,omitempty"`
	Verified    int64  `json:"verified_at"`
	Expires     int64  `json:"expires_at"`
	RetainUntil int64  `json:"retain_until"`
	Objects     int    `json:"objects"`
	Uploaded    int    `json:"uploaded"`
	Heads       int    `json:"heads"`
	Revisions   int    `json:"revisions"`
	Snapshots   int    `json:"snapshots"`
}

func settings(ctx context.Context, dir string) (archive, error) {
	var a archive
	data, err := readPrivate(ctx, filepath.Join(dir, settingsName), maxEvidenceSize)
	if err != nil || json.Unmarshal(data, &a, json.RejectUnknownMembers(true)) != nil {
		return a, errors.New("invalid archive enrollment")
	}
	return a, nil
}

func replace(ctx context.Context, dir, name string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return atomicfile.WriteFile(filepath.Join(dir, name), data, atomicfile.WithPrivate())
}

func saveStatus(ctx context.Context, dir string, res Result) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return replace(ctx, dir, statusName, data)
}

// Run is a single supervised attempt. Only the replica uploader can create
// objects. A retry reconciles any uploads before issuing fresh evidence.
func Run(ctx context.Context, o Options) (res Result, err error) {
	res.Stage = "lock"
	if o.Dir == "" || safefileio.ValidatePrivateDir(o.Dir) != nil {
		return res, errors.New("private protection state is missing or unsafe")
	}
	lockPath := filepath.Join(o.Dir, ".lock")
	if _, err := readPrivate(ctx, lockPath, 0); err != nil {
		return res, errors.New("invalid protection lock")
	}
	lock := flock.New(lockPath, flock.SetFlag(os.O_RDWR))
	held, err := lock.TryLock()
	if err != nil || !held {
		return res, errors.New("cannot acquire exclusive protection lock")
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	res.Stage = "configuration"
	defer func() {
		if err != nil {
			res.Healthy = false
			// A failed refresh must not leave exportable evidence in the outbox.
			// The separate signed anchor still guards subsequent attempts against loss.
			cleanup := context.WithoutCancel(ctx)
			err = errors.Join(err, replace(cleanup, o.Dir, receiptName, nil), saveStatus(cleanup, o.Dir, res))
		}
	}()
	if safefileio.ValidatePrivateDir(filepath.Join(o.Dir, "records")) != nil {
		return res, errors.New("missing or unsafe records directory")
	}
	policy, configHash, err := LoadPolicy(ctx, filepath.Join(o.Dir, policyName))
	if err != nil {
		return res, err
	}
	j, err := newJob(ctx, o, policy)
	if err != nil {
		return res, err
	}
	key, err := policy.signer(ctx, filepath.Join(o.Dir, signingName))
	if err != nil {
		return res, err
	}
	res.Stage = "previous-record"
	anchor, err := ReadReceipt(ctx, filepath.Join(o.Dir, anchorName))
	if err != nil {
		return res, errors.New("cannot load previous signed recovery anchor")
	}
	var previous record
	if string(anchor) != "initial" {
		previous, err = currentRecord(ctx, o.Dir, policy, anchor)
		if err != nil {
			return res, err
		}
		if previous.Bucket != j.Bucket || previous.Endpoint != j.Replica || previous.proof.Verified > time.Now().Unix() {
			return res, errors.New("previous archive identity or verification time mismatch")
		}
	}
	res.Stage = "checkpoint"
	cp, err := readPrivate(ctx, o.Checkpoint, maxCheckpoint)
	if err != nil || len(cp) == 0 {
		return res, errors.New("cannot read private signed writer checkpoint")
	}
	rec, err := j.check(ctx, cp, previous.Objects, &res)
	if err != nil {
		return res, err
	}
	res.Stage = "record"
	wire, err := rec.persist(ctx, o.Dir, policy, key)
	if err != nil {
		return res, err
	}
	res.Stage = "publish"
	current, err := readPrivate(ctx, o.Checkpoint, maxCheckpoint)
	if err != nil || !bytes.Equal(current, cp) {
		return res, errors.New("writer checkpoint changed during verification")
	}
	_, currentPolicy, err := LoadPolicy(ctx, filepath.Join(o.Dir, policyName))
	if err != nil || configHash != currentPolicy {
		return res, errors.New("verifier policy changed during verification")
	}
	if err := policy.Verify(wire, j.Bucket, j.Replica, sha256.Sum256(cp), time.Now()); err != nil {
		return res, err
	}
	proof, err := policy.authenticate(wire)
	if err != nil {
		return res, err
	}
	res.Record = proof.Inventory
	res.Verified = proof.Verified
	res.Expires = proof.Expires
	res.RetainUntil = proof.RetainUntil
	if err := replace(ctx, o.Dir, anchorName, wire); err != nil {
		return res, err
	}
	if err := replace(ctx, o.Dir, receiptName, wire); err != nil {
		return res, err
	}
	res.Stage = "verified"
	res.Healthy = true
	return res, saveStatus(ctx, o.Dir, res)
}

// Reclaim only a marked stage produced by this issuer, under its exclusive
// lock. An arbitrary private directory named stage is never ours to delete.
func (j job) prepareStage(ctx context.Context) error {
	marker := []byte("agentsview-protection-stage-v1:" + hash(j.policy.PublicKey))
	if _, err := os.Lstat(j.stage); !errors.Is(err, os.ErrNotExist) {
		if err := safefileio.ValidatePrivateDir(j.stage); err != nil {
			return err
		}
		data, err := readPrivate(ctx, filepath.Join(j.stage, ".owner"), 128)
		if err != nil || !bytes.Equal(data, marker) {
			return errors.New("unrecognized verifier staging directory, preserve it and check state")
		}
		if err := os.RemoveAll(j.stage); err != nil {
			return err
		}
	}
	return publish(ctx, j.stage, map[string][]byte{".owner": marker}, "source", "replica")
}

func (j job) check(ctx context.Context, cp []byte, prior map[string]pin, res *Result) (rec record, err error) {
	res.Stage = "staging"
	if err := j.prepareStage(ctx); err != nil {
		return rec, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(j.stage)) }()
	res.Stage = "primary-list"
	from, err := j.source.list(ctx, false)
	if err != nil {
		return rec, err
	}
	res.Stage = "primary-restore"
	c, err := j.freeze(ctx, cp, from)
	if err != nil {
		return rec, err
	}
	if c.CheckpointSHA256 != hash(cp) {
		return rec, errors.New("frozen primary checkpoint changed")
	}
	res.Heads = c.Heads
	res.Snapshots = c.Snapshots
	res.Revisions = c.Revisions
	res.Objects = len(c.Keys)
	res.Stage = "replica"
	rec, versions, err := j.replicate(ctx, c, from, prior, res)
	if err != nil {
		return rec, err
	}
	res.Stage = "recheck"
	if err := stable(ctx, j.source, false, from); err != nil {
		return rec, fmt.Errorf("primary: %w", err)
	}
	if err := stable(ctx, j.target, true, versions); err != nil {
		return rec, fmt.Errorf("replica: %w", err)
	}
	rec.checkpoint = cp
	return rec, nil
}

// Status checks the local outbox, signature, lifetime and recovery inventory.
// No credentials or network access are needed.
func Status(ctx context.Context, dir, checkpoint string, warnBefore time.Duration) (res Result, err error) {
	defer func() {
		if err != nil {
			res.Healthy = false
		}
	}()
	if dir == "" || safefileio.ValidatePrivateDir(dir) != nil || safefileio.ValidatePrivateDir(filepath.Join(dir, "records")) != nil {
		return res, errors.New("private verifier directory required")
	}
	data, err := readPrivate(ctx, filepath.Join(dir, statusName), maxEvidenceSize)
	if err != nil || json.Unmarshal(data, &res, json.RejectUnknownMembers(true)) != nil {
		return res, errors.New("no valid verifier status, run verification")
	}
	if !res.Healthy {
		return res, errors.New("last verification failed, review the verifier log")
	}
	policy, _, err := LoadPolicy(ctx, filepath.Join(dir, policyName))
	if err != nil {
		return res, err
	}
	a, err := settings(ctx, dir)
	if err != nil {
		return res, err
	}
	wire, err := ReadReceipt(ctx, filepath.Join(dir, receiptName))
	if err != nil {
		return res, errors.New("receipt unavailable")
	}
	anchor, err := ReadReceipt(ctx, filepath.Join(dir, anchorName))
	if err != nil || !bytes.Equal(anchor, wire) {
		return res, errors.New("receipt out of sync with latest record")
	}
	rec, err := currentRecord(ctx, dir, policy, wire)
	if err != nil {
		return res, err
	}
	if res.Record != rec.proof.Inventory || res.Verified != rec.proof.Verified || res.Expires != rec.proof.Expires ||
		res.RetainUntil != rec.proof.RetainUntil || res.Objects != len(rec.Objects) {
		return res, errors.New("status does not match signed inventory")
	}
	if checkpoint != "" {
		cp, err := readPrivate(ctx, checkpoint, maxCheckpoint)
		if err != nil || !bytes.Equal(cp, rec.checkpoint) {
			return res, errors.New("checkpoint unavailable or changed since verification")
		}
	}
	now := time.Now()
	if err := policy.Verify(wire, a.Bucket, a.Replica, sha256.Sum256(rec.checkpoint), now); err != nil {
		return res, err
	}
	if warnBefore < 0 {
		return res, errors.New("warning period must not be negative")
	}
	if err := policy.checkDeadline(rec.proof.RetainUntil, now.Add(warnBefore)); err != nil {
		res.Stage = "renewal"
		return res, errors.New("replica retention is approaching the required minimum, extend the protected versions")
	}
	return res, nil
}
