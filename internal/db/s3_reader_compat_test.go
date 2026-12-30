package db_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
)

func TestS3ReaderUpgradeKeepsSessionsWithoutResync(t *testing.T) {
	t.Cleanup(db.EmptyDataVersionScopesAfterForTest(db.S3ReaderDataVersionForTest))
	ctx := t.Context()
	path := db.CreateClosedTestDB(t, filepath.Join(t.TempDir(), "sessions.db"), func(d *db.DB) {
		_, err := d.WriteSessionBatchAtomic(ctx, []db.SessionBatchWrite{db.MessageCountWriteForTest("local", 2)})
		require.NoError(t, err)
		require.NoError(t, d.SetSessionDataVersion(ctx, "local", 277))
	})
	db.ExecRawSQLiteForTest(t, path, "PRAGMA user_version = 277")
	d, err := db.OpenIsolated(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close()) })
	assert.False(t, d.NeedsResync())
	db.RequireSessionMessageCount(t, d, "local", 2)
	assert.GreaterOrEqual(t, d.GetSessionDataVersion(ctx, "local"), db.S3ReaderDataVersionForTest)
	observeS3(t, d, "one")
	var version int
	require.NoError(t, d.Reader().QueryRowContext(ctx, "PRAGMA user_version").Scan(&version))
	assert.Greater(t, version, 277)
}

func TestS3ReaderRequiresVersionBeforeRecordingOrPublishing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	var version int
	require.NoError(t, d.Reader().QueryRowContext(ctx, "PRAGMA user_version").Scan(&version))
	require.Greater(t, version, 277)
	first := observeS3(t, d, "one")
	// An archive waiting for a full resync keeps its old user_version.
	require.NoError(t, d.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "PRAGMA user_version = 277")
		return err
	}))
	_, err := d.ObserveS3Catalog(ctx, "other", "second",
		map[string]db.S3Head{"source": {ID: "one", Generation: 1}},
		map[string]db.S3Position{"one": {Source: "source", Generation: 1}})
	require.ErrorContains(t, err, "archive upgrade")
	var count int
	require.NoError(t, d.Reader().QueryRowContext(ctx, "SELECT count(*) FROM s3_readers").Scan(&count))
	assert.Equal(t, 1, count)
	err = d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1",
		[]db.SessionBatchWrite{s3Write("x", "source", "one", 2)})
	require.ErrorContains(t, err, "archive upgrade")
	s, err := d.GetSession(ctx, "laptop~x")
	require.NoError(t, err)
	assert.Nil(t, s)
}

func TestS3ReaderBlocksReplicationAfterOlderRebuild(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := db.CreateClosedTestDB(t, filepath.Join(t.TempDir(), "sessions.db"), func(d *db.DB) {
		first := observeS3(t, d, "one")
		require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1",
			[]db.SessionBatchWrite{s3Write("x", "source", "one", 1)}))
	})
	// A pre-reader rebuild retained the sessions and their URIs alone.
	db.ExecRawSQLiteForTest(t, path, `DROP TABLE s3_reader_sessions; DROP TABLE s3_reader_sources; DROP TABLE s3_readers;
		PRAGMA user_version = 277`)
	ro := db.OpenReadOnlyTestDB(t, path)
	has, err := ro.HasS3Readers(ctx)
	require.NoError(t, err)
	assert.True(t, has)

	d, err := db.OpenIsolated(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close()) })
	has, err = d.HasS3Readers(ctx)
	require.NoError(t, err)
	assert.True(t, has)
	state, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	assert.Empty(t, state, "the surviving URI cannot prove ownership")
}

func TestS3ReaderBlocksReplicationOfUnboundMaterializations(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		path  string
		block bool
	}{
		{"/other/s3-materialized/desktop/rev/projects/sample.jsonl", true},
		{`C:\profiles\S3-READER-SCRATCH\tree\sample.jsonl`, true},
		{"/other/s3-materialized-backup/projects/sample.jsonl", false},
		{"s3://archive/s3-materialized/raw/claude/sample.jsonl", false},
	} {
		d := dbtest.OpenTestDB(t)
		w := db.MessageCountWriteForTest("local", 1)
		w.Session.FilePath = &tc.path
		_, err := d.WriteSessionBatchAtomic(t.Context(), []db.SessionBatchWrite{w})
		require.NoError(t, err)
		has, err := d.HasS3Readers(t.Context())
		require.NoError(t, err)
		assert.Equal(t, tc.block, has, tc.path)
	}
}
