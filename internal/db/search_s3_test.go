package db

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3SearchManifestAcrossModes(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	requireFTS(t, d)
	const id = "laptop~match"
	source, manifest := strings.Repeat("a", 64), strings.Repeat("b", 64)
	insertSession(t, d, id, "project", func(s *Session) {
		s.Machine = "laptop"
		s.FilePath = new(S3SessionPath("laptop", source, manifest))
		s.UserMessageCount = 2
	})
	insertMessages(t, d, userMsg(id, 0, "needle example"))
	d.SetVectorSearcher(&fakeVectorSearcher{hits: []VectorHit{{SessionID: id, Ordinal: 0, Score: 0.8, Snippet: "needle example"}}})
	for _, tc := range []struct{ mode, pattern string }{
		{"substring", "needle"},
		{"substring", "example needle"},
		{"regex", "need.e"},
		{"literal", "needle"},
		{"fts", "needle"},
		{"fts", "needle example"},
		{"terms", "needle example"},
		{"semantic", "needle"},
		{"hybrid", "needle"},
	} {

		page, err := d.SearchContent(t.Context(), ContentSearchFilter{Pattern: tc.pattern, Mode: tc.mode})
		require.NoError(t, err, "%+v", tc)
		require.Len(t, page.Matches, 1, "%+v", tc)
		assert.Equal(t, manifest, page.Matches[0].S3ManifestID, "%+v", tc)
	}
}

func TestS3SearchManifestUsesHitSnapshot(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	requireFTS(t, d)
	ctx := t.Context()
	const id = "laptop~match"
	source, first, second := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	insertSession(t, d, id, "project", func(s *Session) {
		s.Machine = "laptop"
		s.FilePath = new(S3SessionPath("laptop", source, first))
		s.UserMessageCount = 2
	})
	insertMessages(t, d, userMsg(id, 0, "needle"))
	check := func(revision string) {
		t.Helper()
		page, err := d.Search(ctx, SearchFilter{Query: "needle"})
		require.NoError(t, err)
		require.Len(t, page.Results, 1)
		assert.Equal(t, revision, page.Results[0].S3ManifestID)
	}
	check(first)
	f := ContentSearchFilter{Pattern: "needle", Limit: 2, Sources: []string{"messages"}}
	hits, err := searchWithSubstringCandidates(ctx, d, f, [][]string{{f.Pattern}}, func(tx *sql.Tx, candidates substringCandidateFilters) ([]ContentMatch, error) {
		rows, _, err := exactContentRows(ctx, tx, f, candidates, 0)
		require.NoError(t, err)
		// A companion-only update can change the revision without changing any message.
		_, err = d.getWriter().ExecContext(ctx, `UPDATE sessions SET file_path=? WHERE id=?`, S3SessionPath("laptop", source, second), id)
		require.NoError(t, err)
		return rows, nil
	})
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, first, hits[0].S3ManifestID)
	check(second)
	page, err := d.SearchContent(ctx, f)
	require.NoError(t, err)
	require.Len(t, page.Matches, 1)
	assert.Equal(t, second, page.Matches[0].S3ManifestID)
}

func TestS3SearchOmitsUnrelatedPaths(t *testing.T) {
	t.Parallel()
	d := testDB(t)
	digest := strings.Repeat("a", 64)
	for id, path := range map[string]string{
		"laptop~raw":       "s3://bucket/path",
		"laptop~wrong":     S3SessionPath("other", digest, digest),
		"laptop~malformed": S3SessionPath("laptop", digest, "incomplete"),
		"local":            "/example/session.jsonl",
	} {
		insertSession(t, d, id, "project", func(s *Session) {
			s.Machine = "laptop"
			s.FilePath = &path
			s.UserMessageCount = 2
		})
		insertMessages(t, d, userMsg(id, 0, "needle"))
	}
	page, err := d.SearchContent(t.Context(), ContentSearchFilter{Pattern: "needle"})
	require.NoError(t, err)
	require.Len(t, page.Matches, 4)
	for _, m := range page.Matches {
		assert.Empty(t, m.S3ManifestID, m.SessionID)
	}
}
