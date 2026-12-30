package s3protect

import (
	"context"
	"crypto/ed25519"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/safefileio"
)

func initVerifier(t *testing.T) (string, archive, Policy, ed25519.PrivateKey) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "verifier")
	ctx := t.Context()
	require.NoError(t, Init(ctx, dir, "test-bucket", "https://primary.example", "https://replica.example", time.Hour, false))
	require.NoError(t, safefileio.ValidatePrivateDir(dir))
	require.NoError(t, safefileio.ValidatePrivateDir(filepath.Join(dir, "records")))
	a, err := settings(ctx, dir)
	require.NoError(t, err)
	policy, _, err := LoadPolicy(ctx, filepath.Join(dir, policyName))
	require.NoError(t, err)
	key, err := policy.signer(ctx, filepath.Join(dir, signingName))
	require.NoError(t, err)
	return dir, a, policy, key
}

func TestProtectionEnrollment(t *testing.T) {
	t.Parallel()
	dir, a, policy, _ := initVerifier(t)
	require.Equal(t, int64(3600), policy.MinimumRemaining)
	require.Error(t, Init(t.Context(), dir, a.Bucket, a.Primary, a.Replica, time.Hour, false))
	for _, tc := range []struct {
		source, replica string
		allow           bool
	}{
		{"https://host.example:443", "https://HOST.example.", false},
		{"http://localhost:123", "http://127.0.0.1:124", true},
		{"http://127.0.0.1:123", "http://127.0.0.1:124", false},
		{"http://[::1]:123", "http://127.0.0.1:123", true},
		{"https://host.example/path", a.Replica, false},
		{"https://user@host.example", a.Replica, false},
	} {
		_, err := bind(a.Bucket, tc.source, tc.replica, tc.allow)
		require.Error(t, err)
	}
	_, err := Status(t.Context(), dir, "", 0)
	require.Error(t, err)
	o := Options{Dir: dir, Primary: Access{ID: "same", Endpoint: a.Primary}, Reader: Access{ID: "same", Endpoint: a.Replica}}
	_, err = newJob(t.Context(), o, policy)
	require.ErrorContains(t, err, "distinct")
}

func TestProtectionRecordAndHealth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir, a, policy, key := initVerifier(t)
	cp := []byte("checkpoint")
	var rec record
	rec.inventory = inventory{
		Bucket: a.Bucket, Endpoint: a.Replica, Checkpoint: hash(cp),
		Objects: map[string]pin{s3layout.ModeKey: {Version: "one", Digest: hash([]byte("marker")), Size: 6, Until: time.Now().UTC().Add(2 * time.Hour)}},
	}
	rec.checkpoint = cp
	wire, err := rec.persist(ctx, dir, policy, key)
	require.NoError(t, err)
	proof, err := policy.authenticate(wire)
	require.NoError(t, err)
	result := Result{Healthy: true, Stage: "verified", Verified: proof.Verified, Expires: proof.Expires, RetainUntil: proof.RetainUntil, Record: proof.Inventory, Objects: 1}
	for _, name := range []string{receiptName, anchorName} {
		require.NoError(t, replace(ctx, dir, name, wire))
	}
	require.NoError(t, saveStatus(ctx, dir, result))
	got, err := Status(ctx, dir, "", 0)
	require.NoError(t, err)
	require.Equal(t, result, got)
	got, err = Status(ctx, dir, "", 2*time.Hour)
	require.ErrorContains(t, err, "extend")
	require.False(t, got.Healthy)
	require.NoError(t, replace(ctx, dir, "inbox", []byte("different")))
	_, err = Status(ctx, dir, filepath.Join(dir, "inbox"), 0)
	require.ErrorContains(t, err, "checkpoint")
	// A valid, older signature cannot be substituted for a named selection.
	curr := filepath.Join(dir, "records", proof.Inventory)
	other := filepath.Join(dir, "records", strings.Repeat("a", 64))
	require.NoError(t, os.Rename(curr, other))
	_, err = readRecord(ctx, other, policy)
	require.ErrorContains(t, err, "inventory")
	require.NoError(t, os.Rename(other, curr))
	require.NoError(t, replace(ctx, curr, inventoryName, []byte("{}")))
	_, err = rec.persist(ctx, dir, policy, key)
	require.ErrorContains(t, err, "inventory")
	_, err = Status(ctx, dir, "", 0)
	require.Error(t, err)
}

func TestProtectionLockAndOutbox(t *testing.T) {
	t.Parallel()
	dir, _, _, _ := initVerifier(t)
	ctx := t.Context()
	data := []byte("outbox")
	require.NoError(t, replace(ctx, dir, receiptName, data))
	require.NoError(t, replace(ctx, dir, ".lock", []byte("unexpected")))
	_, err := Run(ctx, Options{Dir: dir})
	require.ErrorContains(t, err, "invalid protection lock")
	require.NoError(t, replace(ctx, dir, ".lock", nil))
	lock := flock.New(filepath.Join(dir, ".lock"), flock.SetFlag(os.O_RDWR))
	held, err := lock.TryLock()
	require.NoError(t, err)
	require.True(t, held)
	t.Cleanup(func() { require.NoError(t, lock.Close()) })
	_, err = Run(ctx, Options{Dir: dir})
	require.ErrorContains(t, err, "exclusive")
	read := func() []byte {
		wire, err := ReadReceipt(ctx, filepath.Join(dir, receiptName))
		require.NoError(t, err)
		return wire
	}
	require.Equal(t, data, read())
	require.NoError(t, lock.Unlock())
	require.NoError(t, os.Remove(filepath.Join(dir, "records")))
	_, err = Run(ctx, Options{Dir: dir})
	require.ErrorContains(t, err, "records")
	require.Empty(t, read())
}

func TestStagingCleanupOnlyReclaimsOwnedWork(t *testing.T) {
	t.Parallel()
	dir, _, policy, _ := initVerifier(t)
	j := job{stage: filepath.Join(dir, "stage"), policy: policy}
	ctx := t.Context()
	require.NoError(t, j.prepareStage(ctx))
	for _, name := range []string{".", "source", "replica"} {
		require.NoError(t, safefileio.ValidatePrivateDir(filepath.Join(j.stage, name)))
	}
	marker := filepath.Join(j.stage, ".owner")
	stale := filepath.Join(j.stage, "partial")
	require.NoError(t, os.WriteFile(stale, nil, 0o600))
	require.NoError(t, j.prepareStage(ctx))
	_, err := os.Stat(stale)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.Remove(marker))
	require.NoError(t, os.WriteFile(stale, nil, 0o600))
	require.Error(t, j.prepareStage(ctx))
	require.FileExists(t, stale)
}

func TestProtectedCopyPlan(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	object := raws3.EncryptedPrefix + "/objects/" + strings.Repeat("e", 64)
	keys := []string{object, s3layout.ModeKey}
	source := map[string]slot{}
	for _, k := range keys {
		path := objectPath(dir, k)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
		source[k] = slot{Size: 3}
	}
	_, plan, err := planCopy(t.Context(), dir, keys, source, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []string{s3layout.ModeKey, object}, plan)
	old := map[string]pin{object: {Version: "one", Size: 3, Digest: hash([]byte("abc"))}}
	to := map[string]slot{object: {Size: 3, Version: "two"}}
	_, _, err = planCopy(t.Context(), dir, keys, source, to, old)
	require.ErrorContains(t, err, "changed")
	require.Error(t, checkCapacity(source, 5))
}

type retentionReplica struct {
	versions map[string]slot
	unlocked string
	created  []string
	fetched  []string
}

func (r *retentionReplica) list(context.Context, bool) (map[string]slot, error) {
	return maps.Clone(r.versions), nil
}

func (r *retentionReplica) create(_ context.Context, key, _ string, size int64) error {
	r.created = append(r.created, key)
	r.versions[key] = slot{Size: size, Version: "new"}
	return nil
}

func (r *retentionReplica) fetch(_ context.Context, key string, _ slot, path string) (time.Time, error) {
	r.fetched = append(r.fetched, key)
	if key == r.unlocked {
		return time.Time{}, errors.New("missing COMPLIANCE retention")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return time.Time{}, err
	}
	return time.Now().Add(2 * time.Hour), os.WriteFile(path, []byte("abc"), 0o600)
}

func TestReplicaChecksFirstNewVersionBeforeRestOfBatch(t *testing.T) {
	t.Parallel()
	object := raws3.EncryptedPrefix + "/objects/" + strings.Repeat("a", 64)
	commit := raws3.EncryptedPrefix + "/commits/" + strings.Repeat("b", 64) + "/00000000000000000001"
	for _, tc := range []struct {
		name     string
		unlocked string
		want     []string
	}{
		{"empty replica", s3layout.ModeKey, []string{s3layout.ModeKey}},
		{"defaults disabled after initial copy", object, []string{object}},
		{"later version still checked", commit, []string{object, commit}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			replica := &retentionReplica{versions: map[string]slot{}, unlocked: tc.unlocked}
			if tc.unlocked != s3layout.ModeKey {
				replica.versions[s3layout.ModeKey] = slot{Size: 3, Version: "old"}
			}
			j := job{stage: t.TempDir(), target: replica, writer: replica, policy: Policy{MinimumRemaining: 3600}}
			c := raws3.Coverage{Keys: []string{commit, object, s3layout.ModeKey}}
			source := map[string]slot{}
			for _, k := range c.Keys {
				path := objectPath(filepath.Join(j.stage, "source"), k)
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
				require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
				source[k] = slot{Size: 3}
			}
			var res Result
			_, _, err := j.replicate(t.Context(), c, source, nil, &res)
			require.ErrorContains(t, err, "missing COMPLIANCE retention")
			require.Equal(t, tc.want, replica.created)
			require.Equal(t, len(tc.want), res.Uploaded)
			require.Equal(t, []string{s3layout.ModeKey, object, commit}[:len(replica.versions)], replica.fetched)
		})
	}
}

type versionFixture struct{ called int }

func (v *versionFixture) fetchRecovery(_ context.Context, _ string, item slot, path string) error {
	v.called++
	if item.Version != "original" {
		return errors.New("wrong version")
	}
	return os.WriteFile(path, []byte("old"), 0o600)
}

func TestRecoveryOnlyReadsPinnedSelection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	reader := new(versionFixture)
	var rec record
	rec.inventory = inventory{Objects: map[string]pin{
		s3layout.ModeKey: {Version: "original", Size: 3, Digest: hash([]byte("old"))},
		"unrelated":      {Version: "missing", Size: 1000},
	}}
	keys := []string{s3layout.ModeKey}
	_, err := rec.download(ctx, reader, t.TempDir(), keys, 2)
	require.Error(t, err)
	require.Zero(t, reader.called)
	_, err = rec.download(ctx, reader, t.TempDir(), keys, 3)
	require.NoError(t, err)
	require.Equal(t, 1, reader.called)
	changed := rec.Objects[s3layout.ModeKey]
	changed.Digest = hash([]byte("new"))
	rec.Objects[s3layout.ModeKey] = changed
	_, err = rec.download(ctx, reader, t.TempDir(), keys, 3)
	require.ErrorContains(t, err, "differ")
}
