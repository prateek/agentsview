package db

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func s3Write(id, source, revision string, n int) SessionBatchWrite {
	w := messageCountWrite("laptop~"+id, n)
	w.Session.Machine = "laptop"
	w.Session.FilePath = new("s3-archive://laptop/" + source + "/" + revision)
	return w
}

func observeS3(t *testing.T, d *DB, ids ...string) S3State {
	t.Helper()
	history := make(map[string]S3Position)
	for i, id := range ids {
		history[id] = S3Position{Source: "source", Generation: int64(i + 1)}
	}
	head := S3Head{ID: ids[len(ids)-1], Generation: int64(len(ids))}
	states, err := d.ObserveS3Catalog(t.Context(), "laptop", "bucket", map[string]S3Head{"source": head}, history)
	require.NoError(t, err)
	require.Equal(t, head, states["source"].Observed)
	return states["source"]
}

func TestS3ReaderObservationsSurviveFailedParse(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testDB(t)
	has, err := d.HasS3Readers(ctx)
	require.NoError(t, err)
	require.False(t, has)
	first := observeS3(t, d, "one")
	has, err = d.HasS3Readers(ctx)
	require.NoError(t, err)
	require.True(t, has)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []SessionBatchWrite{s3Write("s", "source", "one", 1)}))
	second := observeS3(t, d, "one", "two")
	assert.Equal(t, "one", second.Indexed)
	heads := map[string]S3Head{"source": {ID: "three", Generation: 3}}
	history := map[string]S3Position{"one": {Source: "source", Generation: 1}, "two": {Source: "source", Generation: 2}, "three": {Source: "source", Generation: 3}}
	for _, tc := range []struct {
		name, machine, binding string
		heads                  map[string]S3Head
		history                map[string]S3Position
	}{
		{"omission", "laptop", "bucket", nil, nil},
		{"rollback", "laptop", "bucket", map[string]S3Head{"source": first.Observed}, history},
		{"fork", "laptop", "bucket", heads, map[string]S3Position{"one": history["one"], "three": history["three"]}},
		{"wrong source", "laptop", "bucket", heads, map[string]S3Position{"two": {Source: "another", Generation: 2}, "three": history["three"]}},
		{"wrong generation", "laptop", "bucket", heads, map[string]S3Position{"two": {Source: "source", Generation: 1}, "three": history["three"]}},
		{"rename", "desktop", "bucket", heads, history},
		{"replacement", "laptop", "new", heads, history},
		{"local alias", "local", "new", heads, history},
	} {
		_, err := d.ObserveS3Catalog(ctx, tc.machine, tc.binding, tc.heads, tc.history)
		require.ErrorIs(t, err, ErrArchiveSourceConflict, tc.name)
		states, err := d.S3ReaderProgress(ctx, "laptop")
		require.NoError(t, err)
		assert.Equal(t, second, states["source"].S3State)
	}
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "one"))
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "two"), ErrArchiveSourceConflict)
	third := observeS3(t, d, "one", "two", "three")
	require.ErrorIs(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", []SessionBatchWrite{s3Write("s", "source", "two", 2)}), ErrArchiveSourceConflict)
	requireSessionMessageCount(t, d, "laptop~s", 1)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v2", []SessionBatchWrite{s3Write("s", "source", "three", 3)}))
	requireSessionMessageCount(t, d, "laptop~s", 3)
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "one"), ErrArchiveSourceConflict)
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "three"))
	require.ErrorIs(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v1", []SessionBatchWrite{s3Write("s", "source", "three", 1)}), ErrArchiveSourceConflict)
	requireSessionMessageCount(t, d, "laptop~s", 3)
}

func TestS3ReaderAtomicContentAndLocalDecisions(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	ctx := t.Context()
	first := observeS3(t, d, "one")
	const id = "laptop~a"
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []SessionBatchWrite{
		s3Write("a", "source", "one", 1), s3Write("b", "source", "one", 2),
	}))
	require.NoError(t, d.RenameSession(ctx, id, new("My title")))
	_, err := d.StarSession(ctx, id)
	require.NoError(t, err)
	second := observeS3(t, d, "one", "two")
	writes := []SessionBatchWrite{s3Write("a", "source", "two", 3), s3Write("b", "source", "two", 1)}
	publish := func() error { return d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", writes) }
	require.NoError(t, d.SoftDeleteSession(ctx, "laptop~b"))
	require.ErrorIs(t, publish(), ErrSessionTrashed)
	requireSessionMessageCount(t, d, id, 1)
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", id, "one"))
	status, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, second, status["source"].S3State)
	_, err = d.RestoreSession(ctx, "laptop~b")
	require.NoError(t, err)
	require.NoError(t, publish())
	requireSessionMessageCount(t, d, id, 3)
	requireSessionMessageCount(t, d, "laptop~b", 1)
	s, err := d.GetSessionFull(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, s)
	assert.Equal(t, new("My title"), s.DisplayName)
	stars, err := d.ListStarredSessionIDs(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{id}, stars)
	require.NoError(t, d.DeleteSession(ctx, "laptop~b"))
	third := observeS3(t, d, "one", "two", "three")
	require.ErrorIs(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v2", []SessionBatchWrite{
		s3Write("a", "source", "three", 1), s3Write("b", "source", "three", 1),
	}), ErrSessionExcluded)
	requireSessionMessageCount(t, d, id, 3)
	_, err = d.WriteSessionBatchAtomic(ctx, writes)
	require.ErrorIs(t, err, ErrArchiveSourceConflict)
}

func TestS3ReaderOwnershipSurvivesRebuild(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	ctx := t.Context()
	first := observeS3(t, d, "one")
	write := s3Write("x", "source", "one", 2)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []SessionBatchWrite{write}))
	second := observeS3(t, d, "one", "two")
	next := testDB(t)
	require.NoError(t, next.CopyArchiveIdentityFrom(ctx, d.Path()))
	require.NoError(t, next.CopyAttachedArchiveStateFrom(ctx, d.Path()))
	prefixes, err := next.AttachedArchiveIDPrefixes(ctx)
	require.NoError(t, err)
	assert.Contains(t, prefixes, "laptop~")
	require.ErrorIs(t, next.UpsertSession(ctx, write.Session), ErrArchiveSourceConflict)
	require.NoError(t, d.CloseConnections(ctx))
	_, err = next.CopyOrphanedDataFrom(ctx, d.Path())
	require.NoError(t, err)
	require.NoError(t, next.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~x", "one"))
	status, err := next.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, second, status["source"].S3State)
	require.NoError(t, next.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v1", []SessionBatchWrite{s3Write("x", "source", "two", 3)}))
	requireSessionMessageCount(t, next, "laptop~x", 3)
	_, err = next.DeleteParserExcludedSessions(ctx, []string{"laptop~x"})
	require.ErrorIs(t, err, ErrArchiveSourceConflict)
}

func TestS3ReaderRejectsMismatchedOwnership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testDB(t)
	first := observeS3(t, d, "one")
	publish := func(writes ...SessionBatchWrite) error {
		return d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", writes)
	}
	require.Error(t, publish())
	correct := s3Write("x", "source", "one", 1)
	require.ErrorIs(t, publish(correct, correct), ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("x", "other", "one", 1)), ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("x", "source", "two", 1)), ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("another~x", "source", "one", 1)), ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(archiveProvenanceWrite(t, d)), ErrArchiveSourceConflict)
	unowned := messageCountWrite(correct.Session.ID, 2)
	_, err := d.WriteSessionBatchAtomic(ctx, []SessionBatchWrite{unowned})
	require.NoError(t, err)
	require.ErrorIs(t, publish(correct), ErrArchiveSourceConflict)
	requireSessionMessageCount(t, d, correct.Session.ID, 2)
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", correct.Session.ID, "one"), ErrArchiveSourceConflict)
	require.NoError(t, d.SetSyncState(ctx, MachineAliasKeyPrefix+"laptop", "local"))
	require.ErrorIs(t, publish(s3Write("y", "source", "one", 1)), ErrArchiveSourceConflict)
}

func TestS3ReaderStatusBeforeMigration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := createClosedTestDB(t, tempDBPath(t, "sessions.db"), nil)
	execRawSQLite(t, path, `DROP TABLE s3_reader_sessions; DROP TABLE s3_reader_sources; DROP TABLE s3_readers`)
	d := openReadOnlyTestDB(t, path)
	progress, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	assert.Equal(t, map[string]S3Progress{}, progress)
	_, err = d.ObserveS3Catalog(ctx, "laptop", "bucket", nil, nil)
	require.ErrorIs(t, err, ErrReadOnly)
}

func TestS3ReaderRejectsMissingSessionInReplacement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := testDB(t)
	first := observeS3(t, d, "one")
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []SessionBatchWrite{
		s3Write("a", "source", "one", 1), s3Write("b", "source", "one", 2),
	}))
	second := observeS3(t, d, "one", "two")
	for _, replacement := range [][]SessionBatchWrite{
		{s3Write("a", "source", "two", 3)},
		{s3Write("a", "source", "two", 3), s3Write("c", "source", "two", 2)},
	} {
		err := d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", replacement)
		require.ErrorIs(t, err, ErrArchiveSourceConflict)
		status, err := d.S3ReaderProgress(ctx, "laptop")
		require.NoError(t, err)
		require.Equal(t, second, status["source"].S3State)
		require.Equal(t, "one", status["source"].Indexed)
		requireSessionMessageCount(t, d, "laptop~a", 1)
		requireSessionMessageCount(t, d, "laptop~b", 2)
		for _, id := range []string{"laptop~a", "laptop~b"} {
			require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", id, "one"))
		}
	}
	// A durable reservation outlives a permanent deletion but does not
	// require future generations to include the excluded session.
	require.NoError(t, d.DeleteSession(ctx, "laptop~b"))
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", []SessionBatchWrite{s3Write("a", "source", "two", 3)}))
	requireSessionMessageCount(t, d, "laptop~a", 3)
}

func TestS3ReaderProgressListsVisibleSessionsBySource(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	ctx := t.Context()
	heads := map[string]S3Head{
		"source":  {ID: "one", Generation: 1},
		"other":   {ID: "two", Generation: 1},
		"pending": {ID: "three", Generation: 1},
	}
	history := make(map[string]S3Position)
	for source, head := range heads {
		history[head.ID] = S3Position{Source: source, Generation: head.Generation}
	}
	states, err := d.ObserveS3Catalog(ctx, "laptop", "bucket", heads, history)
	require.NoError(t, err)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", states["source"], "v1", []SessionBatchWrite{
		s3Write("z", "source", "one", 1), s3Write("deleted", "source", "one", 1),
		s3Write("a", "source", "one", 1), s3Write("trashed", "source", "one", 1),
	}))
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "other", states["other"], "v1", []SessionBatchWrite{
		s3Write("b", "other", "two", 1),
	}))
	require.NoError(t, d.SoftDeleteSession(ctx, "laptop~trashed"))
	require.NoError(t, d.DeleteSession(ctx, "laptop~deleted"))
	heads["source"] = S3Head{ID: "four", Generation: 2}
	history["four"] = S3Position{Source: "source", Generation: 2}
	states, err = d.ObserveS3Catalog(ctx, "laptop", "bucket", heads, history)
	require.NoError(t, err)
	progress, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	assert.Equal(t, map[string]S3Progress{
		"source":  {S3State: states["source"], Sessions: []string{"laptop~a", "laptop~z"}},
		"other":   {S3State: states["other"], Sessions: []string{"laptop~b"}},
		"pending": {S3State: states["pending"], Sessions: []string{}},
	}, progress)
	progress, err = d.S3ReaderProgress(ctx, "desktop")
	require.NoError(t, err)
	assert.Empty(t, progress)
}
