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

func s3Write(id, source, revision string, n int) db.SessionBatchWrite {
	w := db.MessageCountWriteForTest("laptop~"+id, n)
	w.Session.Machine = "laptop"
	w.Session.FilePath = new("s3-archive://laptop/" + source + "/" + revision)
	return w
}

func observeS3(t *testing.T, d *db.DB, ids ...string) db.S3State {
	t.Helper()
	history := make(map[string]db.S3Position)
	for i, id := range ids {
		history[id] = db.S3Position{Source: "source", Generation: int64(i + 1)}
	}
	head := db.S3Head{ID: ids[len(ids)-1], Generation: int64(len(ids))}
	states, err := d.ObserveS3Catalog(t.Context(), "laptop", "bucket", map[string]db.S3Head{"source": head}, history)
	require.NoError(t, err)
	require.Equal(t, head, states["source"].Observed)
	return states["source"]
}

func TestS3ReaderObservationsSurviveFailedParse(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	has, err := d.HasS3Readers(ctx)
	require.NoError(t, err)
	require.False(t, has)
	first := observeS3(t, d, "one")
	has, err = d.HasS3Readers(ctx)
	require.NoError(t, err)
	require.True(t, has)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []db.SessionBatchWrite{s3Write("s", "source", "one", 1)}))
	second := observeS3(t, d, "one", "two")
	assert.Equal(t, "one", second.Indexed)
	heads := map[string]db.S3Head{"source": {ID: "three", Generation: 3}}
	history := map[string]db.S3Position{"one": {Source: "source", Generation: 1}, "two": {Source: "source", Generation: 2}, "three": {Source: "source", Generation: 3}}
	for _, tc := range []struct {
		name, machine, binding string
		heads                  map[string]db.S3Head
		history                map[string]db.S3Position
	}{
		{"omission", "laptop", "bucket", nil, nil},
		{"rollback", "laptop", "bucket", map[string]db.S3Head{"source": first.Observed}, history},
		{"fork", "laptop", "bucket", heads, map[string]db.S3Position{"one": history["one"], "three": history["three"]}},
		{"wrong source", "laptop", "bucket", heads, map[string]db.S3Position{"two": {Source: "another", Generation: 2}, "three": history["three"]}},
		{"wrong generation", "laptop", "bucket", heads, map[string]db.S3Position{"two": {Source: "source", Generation: 1}, "three": history["three"]}},
		{"rename", "desktop", "bucket", heads, history},
		{"replacement", "laptop", "new", heads, history},
		{"local alias", "local", "new", heads, history},
	} {
		_, err := d.ObserveS3Catalog(ctx, tc.machine, tc.binding, tc.heads, tc.history)
		require.ErrorIs(t, err, db.ErrArchiveSourceConflict, tc.name)
		states, err := d.S3ReaderProgress(ctx, "laptop")
		require.NoError(t, err)
		assert.Equal(t, second, states["source"].S3State)
	}
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "one"))
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "two"), db.ErrArchiveSourceConflict)
	third := observeS3(t, d, "one", "two", "three")
	require.ErrorIs(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", []db.SessionBatchWrite{s3Write("s", "source", "two", 2)}), db.ErrArchiveSourceConflict)
	db.RequireSessionMessageCount(t, d, "laptop~s", 1)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v2", []db.SessionBatchWrite{s3Write("s", "source", "three", 3)}))
	db.RequireSessionMessageCount(t, d, "laptop~s", 3)
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "one"), db.ErrArchiveSourceConflict)
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~s", "three"))
	require.ErrorIs(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v1", []db.SessionBatchWrite{s3Write("s", "source", "three", 1)}), db.ErrArchiveSourceConflict)
	db.RequireSessionMessageCount(t, d, "laptop~s", 3)
}

func TestS3ReaderAtomicContentAndLocalDecisions(t *testing.T) {
	t.Parallel()
	d := dbtest.OpenTestDB(t)
	ctx := t.Context()
	first := observeS3(t, d, "one")
	const id = "laptop~a"
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []db.SessionBatchWrite{
		s3Write("a", "source", "one", 1), s3Write("b", "source", "one", 2),
	}))
	require.NoError(t, d.RenameSession(ctx, id, new("My title")))
	_, err := d.StarSession(ctx, id)
	require.NoError(t, err)
	second := observeS3(t, d, "one", "two")
	writes := []db.SessionBatchWrite{s3Write("a", "source", "two", 3), s3Write("b", "source", "two", 1)}
	publish := func(expected db.S3State) error {
		return d.PublishS3Source(ctx, "laptop", "bucket", "source", expected, "v2", writes)
	}
	require.NoError(t, d.SoftDeleteSession(ctx, "laptop~b"))
	require.NoError(t, publish(second))
	db.RequireSessionMessageCount(t, d, id, 3)
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", id, "two"))
	status, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, "two", status["source"].Indexed)
	require.Equal(t, []string{id}, status["source"].Sessions)
	require.Empty(t, status["source"].Historical)
	require.True(t, d.IsSessionTrashed(ctx, "laptop~b"))
	_, err = d.RestoreSession(ctx, "laptop~b")
	require.NoError(t, err)
	db.RequireSessionMessageCount(t, d, "laptop~b", 2)
	require.ErrorIs(t, publish(status["source"].S3State), db.ErrArchiveSourceConflict)
	restored := observeS3(t, d, "one", "two")
	require.NotEqual(t, "v2", restored.Target)
	require.NoError(t, publish(restored))
	db.RequireSessionMessageCount(t, d, "laptop~b", 1)
	s, err := d.GetSessionFull(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, s)
	assert.Equal(t, new("My title"), s.DisplayName)
	stars, err := d.ListStarredSessionIDs(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{id}, stars)
	require.NoError(t, d.DeleteSession(ctx, "laptop~b"))
	third := observeS3(t, d, "one", "two", "three")
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", third, "v2", []db.SessionBatchWrite{
		s3Write("a", "source", "three", 1), s3Write("b", "source", "three", 1),
	}))
	db.RequireSessionMessageCount(t, d, id, 1)
	require.True(t, d.IsSessionExcluded(ctx, "laptop~b"))
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~b", "three"), db.ErrArchiveSourceConflict)
	fourth := observeS3(t, d, "one", "two", "three", "four")
	require.Equal(t, "three", fourth.Indexed)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", fourth, "v2", []db.SessionBatchWrite{
		s3Write("a", "source", "four", 4), s3Write("b", "source", "four", 7),
	}))
	db.RequireSessionMessageCount(t, d, id, 4)
	require.True(t, d.IsSessionExcluded(ctx, "laptop~b"))
	_, err = d.WriteSessionBatchAtomic(ctx, writes)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
}

func TestS3ReaderOwnershipSurvivesRebuild(t *testing.T) {
	t.Parallel()
	d := dbtest.OpenTestDB(t)
	ctx := t.Context()
	first := observeS3(t, d, "one")
	write := s3Write("x", "source", "one", 2)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []db.SessionBatchWrite{write}))
	second := observeS3(t, d, "one", "two")
	next := dbtest.OpenTestDB(t)
	require.NoError(t, next.CopyArchiveIdentityFrom(ctx, d.Path()))
	require.NoError(t, next.CopyAttachedArchiveStateFrom(ctx, d.Path()))
	prefixes, err := next.AttachedArchiveIDPrefixes(ctx)
	require.NoError(t, err)
	assert.Contains(t, prefixes, "laptop~")
	require.ErrorIs(t, next.UpsertSession(ctx, write.Session), db.ErrArchiveSourceConflict)
	require.NoError(t, d.CloseConnections(ctx))
	_, err = next.CopyOrphanedDataFrom(ctx, d.Path())
	require.NoError(t, err)
	require.NoError(t, next.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~x", "one"))
	status, err := next.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, second, status["source"].S3State)
	require.NoError(t, next.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v1", []db.SessionBatchWrite{s3Write("x", "source", "two", 3)}))
	db.RequireSessionMessageCount(t, next, "laptop~x", 3)
	_, err = next.DeleteParserExcludedSessions(ctx, []string{"laptop~x"})
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
}

func TestS3ReaderRejectsMismatchedOwnership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	first := observeS3(t, d, "one")
	publish := func(writes ...db.SessionBatchWrite) error {
		return d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", writes)
	}
	require.Error(t, publish())
	correct := s3Write("x", "source", "one", 1)
	require.ErrorIs(t, publish(correct, correct), db.ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("x", "other", "one", 1)), db.ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("x", "source", "two", 1)), db.ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(s3Write("another~x", "source", "one", 1)), db.ErrArchiveSourceConflict)
	require.ErrorIs(t, publish(archiveProvenanceWrite(t, d)), db.ErrArchiveSourceConflict)
	unowned := db.MessageCountWriteForTest(correct.Session.ID, 2)
	_, err := d.WriteSessionBatchAtomic(ctx, []db.SessionBatchWrite{unowned})
	require.NoError(t, err)
	require.ErrorIs(t, publish(correct), db.ErrArchiveSourceConflict)
	db.RequireSessionMessageCount(t, d, correct.Session.ID, 2)
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", correct.Session.ID, "one"), db.ErrArchiveSourceConflict)
	require.NoError(t, d.SetSyncState(ctx, db.MachineAliasKeyPrefix+"laptop", "local"))
	require.ErrorIs(t, publish(s3Write("y", "source", "one", 1)), db.ErrArchiveSourceConflict)
}

func TestS3ReaderStatusBeforeMigration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := db.CreateClosedTestDB(t, filepath.Join(t.TempDir(), "sessions.db"), nil)
	db.ExecRawSQLiteForTest(t, path, `DROP TABLE s3_reader_sessions; DROP TABLE s3_reader_sources; DROP TABLE s3_readers`)
	d := db.OpenReadOnlyTestDB(t, path)
	progress, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	assert.Equal(t, map[string]db.S3Progress{}, progress)
	_, err = d.ObserveS3Catalog(ctx, "laptop", "bucket", nil, nil)
	require.ErrorIs(t, err, db.ErrReadOnly)
}

func TestS3ReaderRejectsMissingSessionInReplacement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	first := observeS3(t, d, "one")
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []db.SessionBatchWrite{
		s3Write("a", "source", "one", 1), s3Write("b", "source", "one", 2),
	}))
	second := observeS3(t, d, "one", "two")
	for _, replacement := range [][]db.SessionBatchWrite{
		{s3Write("a", "source", "two", 3)},
		{s3Write("a", "source", "two", 3), s3Write("c", "source", "two", 2)},
	} {
		err := d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", replacement)
		require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
		status, err := d.S3ReaderProgress(ctx, "laptop")
		require.NoError(t, err)
		require.Equal(t, second, status["source"].S3State)
		require.Equal(t, "one", status["source"].Indexed)
		db.RequireSessionMessageCount(t, d, "laptop~a", 1)
		db.RequireSessionMessageCount(t, d, "laptop~b", 2)
		for _, id := range []string{"laptop~a", "laptop~b"} {
			require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", id, "one"))
		}
	}
	// A durable reservation outlives a permanent deletion but does not
	// require future generations to include the excluded session.
	require.NoError(t, d.DeleteSession(ctx, "laptop~b"))
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v2", []db.SessionBatchWrite{s3Write("a", "source", "two", 3)}))
	db.RequireSessionMessageCount(t, d, "laptop~a", 3)
}

func TestS3ReaderProgressListsVisibleSessionsBySource(t *testing.T) {
	t.Parallel()
	d := dbtest.OpenTestDB(t)
	ctx := t.Context()
	heads := map[string]db.S3Head{
		"source":  {ID: "one", Generation: 1},
		"other":   {ID: "two", Generation: 1},
		"pending": {ID: "three", Generation: 1},
	}
	history := make(map[string]db.S3Position)
	for source, head := range heads {
		history[head.ID] = db.S3Position{Source: source, Generation: head.Generation}
	}
	states, err := d.ObserveS3Catalog(ctx, "laptop", "bucket", heads, history)
	require.NoError(t, err)
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", states["source"], "v1", []db.SessionBatchWrite{
		s3Write("z", "source", "one", 1), s3Write("deleted", "source", "one", 1),
		s3Write("a", "source", "one", 1), s3Write("trashed", "source", "one", 1),
	}))
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "other", states["other"], "v1", []db.SessionBatchWrite{
		s3Write("b", "other", "two", 1),
	}))
	require.NoError(t, d.SoftDeleteSession(ctx, "laptop~trashed"))
	require.NoError(t, d.DeleteSession(ctx, "laptop~deleted"))
	heads["source"] = db.S3Head{ID: "four", Generation: 2}
	history["four"] = db.S3Position{Source: "source", Generation: 2}
	states, err = d.ObserveS3Catalog(ctx, "laptop", "bucket", heads, history)
	require.NoError(t, err)
	progress, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	assert.Equal(t, map[string]db.S3Progress{
		"source":  {S3State: states["source"], Sessions: []string{"laptop~a", "laptop~z"}},
		"other":   {S3State: states["other"], Sessions: []string{"laptop~b"}},
		"pending": {S3State: states["pending"], Sessions: []string{}},
	}, progress)
	progress, err = d.S3ReaderProgress(ctx, "desktop")
	require.NoError(t, err)
	assert.Empty(t, progress)
}

func TestS3ReaderEmptyCatalogDoesNotClaimIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	states, err := d.ObserveS3Catalog(ctx, "laptop", "premature", nil, nil)
	require.NoError(t, err)
	require.Empty(t, states)
	has, err := d.HasS3Readers(ctx)
	require.NoError(t, err)
	require.False(t, has)
	// Simulate a previous build which recorded a binding without observing any source.
	require.NoError(t, d.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO s3_readers(machine,binding) VALUES ('laptop','premature')`)
		return err
	}))
	first := observeS3(t, d, "one")
	_, err = d.ObserveS3Catalog(ctx, "laptop", "bucket", nil, nil)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	_, err = d.ObserveS3Catalog(ctx, "laptop", "premature", nil, nil)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	_, err = d.ObserveS3Catalog(ctx, "other", "bucket", nil, nil)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	assert.Equal(t, first, observeS3(t, d, "one"))
}

func TestS3ReaderRetainsOmittedClaudeFork(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	publish := func(expected db.S3State, writes ...db.SessionBatchWrite) error {
		return d.PublishS3Source(ctx, "laptop", "bucket", "source", expected, "v1", writes)
	}
	fork := func(rev string, n int) db.SessionBatchWrite {
		w := s3Write("a-branch", "source", rev, n)
		w.Session.ParentSessionID = new("laptop~a")
		w.Session.RelationshipType = "fork"
		return w
	}
	first := observeS3(t, d, "one")
	require.NoError(t, publish(first, s3Write("a", "source", "one", 1), fork("one", 2)))
	// A second parse of unchanged bytes cannot retire a previous member.
	require.ErrorIs(t, publish(observeS3(t, d, "one"), s3Write("a", "source", "one", 1)), db.ErrArchiveSourceConflict)
	second := observeS3(t, d, "one", "two")
	incomplete := s3Write("a", "source", "two", 3)
	incomplete.Session.IsTruncated = true
	require.ErrorContains(t, publish(second, incomplete), "incomplete")
	incomplete.Session.IsTruncated = false
	incomplete.Session.ParserMalformedLines = 1
	require.ErrorContains(t, publish(second, incomplete), "incomplete")
	db.RequireSessionMessageCount(t, d, "laptop~a", 1)
	db.RequireSessionMessageCount(t, d, "laptop~a-branch", 2)
	require.NoError(t, publish(second, s3Write("a", "source", "two", 3)))
	third := observeS3(t, d, "one", "two", "three")
	require.NoError(t, publish(third, s3Write("a", "source", "three", 4)))
	db.RequireSessionMessageCount(t, d, "laptop~a", 4)
	db.RequireSessionMessageCount(t, d, "laptop~a-branch", 2)
	status, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, "three", status["source"].Indexed)
	require.Equal(t, []string{"laptop~a"}, status["source"].Sessions)
	require.Equal(t, map[string]string{"laptop~a-branch": "one"}, status["source"].Historical)
	require.NoError(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~a-branch", "one"))
	require.ErrorIs(t, d.CheckS3Session(ctx, "laptop", "bucket", "source", "laptop~a-branch", "three"), db.ErrArchiveSourceConflict)
	fourth := observeS3(t, d, "one", "two", "three", "four")
	require.NoError(t, publish(fourth, s3Write("a", "source", "four", 5), fork("four", 3)))
	status, err = d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, []string{"laptop~a", "laptop~a-branch"}, status["source"].Sessions)
	require.Empty(t, status["source"].Historical)
	db.RequireSessionMessageCount(t, d, "laptop~a-branch", 3)
}

func TestS3ReaderHiddenIDsRemainReserved(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	first := observeS3(t, d, "one")
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", first, "v1", []db.SessionBatchWrite{s3Write("a", "source", "one", 1)}))
	require.NoError(t, d.DeleteSession(ctx, "laptop~a"))
	second := observeS3(t, d, "one", "two")
	require.NoError(t, d.PublishS3Source(ctx, "laptop", "bucket", "source", second, "v1", []db.SessionBatchWrite{s3Write("a", "source", "two", 2)}))
	status, err := d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Equal(t, "two", status["source"].Indexed)
	require.Empty(t, status["source"].Sessions)
	require.Empty(t, status["source"].Historical)
	heads := map[string]db.S3Head{"source": second.Observed, "another": {ID: "three", Generation: 1}}
	history := map[string]db.S3Position{"two": {Source: "source", Generation: 2}, "three": {Source: "another", Generation: 1}}
	states, err := d.ObserveS3Catalog(ctx, "laptop", "bucket", heads, history)
	require.NoError(t, err)
	err = d.PublishS3Source(ctx, "laptop", "bucket", "another", states["another"], "v1", []db.SessionBatchWrite{s3Write("b", "another", "three", 1), s3Write("a", "another", "three", 1)})
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	status, err = d.S3ReaderProgress(ctx, "laptop")
	require.NoError(t, err)
	require.Empty(t, status["another"].Indexed)
	require.Empty(t, status["another"].Sessions)
}
