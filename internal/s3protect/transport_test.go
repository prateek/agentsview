package s3protect

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/safefileio"
)

func transportRemote(t *testing.T, fn http.HandlerFunc) *remote {
	t.Helper()
	srv := httptest.NewServer(fn)
	t.Cleanup(srv.Close)
	return newRemote(srv.URL, "us-east-1", "test-archive", "scoped-id", "secret", "session")
}

func TestProtectionArchiveKeys(t *testing.T) {
	t.Parallel()
	const prefix = raws3.EncryptedPrefix + "/"
	digest := strings.Repeat("a", 64)
	commit := prefix + "commits/" + digest + "/"
	for _, key := range []string{s3layout.ModeKey, prefix + "objects/" + digest, prefix + "snapshots/" + digest[:32], commit + "00000000000000000001"} {
		assert.True(t, validKey(key), key)
	}
	for _, key := range []string{
		prefix, "objects/" + digest, prefix + "objects/../" + digest,
		prefix + "objects/" + strings.ToUpper(digest), prefix + "snapshots/" + digest,
		commit + "1", commit + "00000000000000000000", commit + "10000000000000000000",
	} {
		assert.False(t, validKey(key), key)
	}
}

const (
	bucketTag  = "<Name>test-archive</Name>"
	objectRow  = "<Key>" + s3layout.ModeKey + "</Key><ETag>&quot;abc&quot;</ETag><Size>3</Size>"
	versionRow = "<Version>" + objectRow + "<IsLatest>true</IsLatest><VersionId>v+1</VersionId></Version>"
)

func TestProtectionPaginatedListings(t *testing.T) {
	t.Parallel()
	key := raws3.EncryptedPrefix + "/objects/" + strings.Repeat("a", 64)
	second := strings.Replace(objectRow, s3layout.ModeKey, key, 1)
	cl := transportRemote(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, s3layout.ReservedPrefix, q.Get("prefix"))
		assert.Equal(t, "1000", q.Get("max-keys"))
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=scoped-id/")
		assert.Equal(t, "session", r.Header.Get("X-Amz-Security-Token"))
		if q.Has("versions") {
			isFirst := !q.Has("key-marker")
			const marker = s3layout.ModeKey + "[minio_cache:v2,return:]"
			row, next := versionRow, "<NextKeyMarker>"+marker+"</NextKeyMarker><NextVersionIdMarker>v+1</NextVersionIdMarker>"
			if !isFirst {
				assert.Equal(t, marker, q.Get("key-marker"))
				assert.Equal(t, "v+1", q.Get("version-id-marker"))
				row, next = strings.Replace(strings.Replace(versionRow, objectRow, second, 1), "v+1", "v2", 1), ""
			}
			fmt.Fprintf(w, "<ListVersionsResult>%s<IsTruncated>%t</IsTruncated>%s%s</ListVersionsResult>", bucketTag, isFirst, row, next)
			return
		}
		assert.Equal(t, "2", q.Get("list-type"))
		isFirst := !q.Has("continuation-token")
		row, next := objectRow, "<NextContinuationToken>next+token</NextContinuationToken>"
		if !isFirst {
			assert.Equal(t, "next+token", q.Get("continuation-token"))
			row, next = second, ""
		}
		fmt.Fprintf(w, "<ListBucketResult>%s<IsTruncated>%t</IsTruncated><KeyCount>1</KeyCount><Contents>%s</Contents>%s</ListBucketResult>", bucketTag, isFirst, row, next)
	})
	for _, versions := range []bool{false, true} {
		items, err := cl.list(t.Context(), versions)
		require.NoError(t, err)
		want := map[string]slot{s3layout.ModeKey: {Size: 3, ETag: `"abc"`}, key: {Size: 3, ETag: `"abc"`}}
		if versions {
			want[s3layout.ModeKey] = slot{3, `"abc"`, "v+1"}
			want[key] = slot{3, `"abc"`, "v2"}
		}
		assert.Equal(t, want, items)
	}
}

func TestProtectionListingRefusesPartialAndShadowedArchives(t *testing.T) {
	t.Parallel()
	const contents = "<Contents>" + objectRow + "</Contents>"
	for _, tc := range []struct {
		name     string
		versions bool
		more     bool
		body     string
	}{
		{"no cursor", false, true, "<KeyCount>1</KeyCount>" + contents},
		{"no count", false, false, contents},
		{"incomplete", false, false, "<KeyCount>2</KeyCount>" + contents},
		{"repeats first page", false, true, "<KeyCount>1</KeyCount>" + contents + "<NextContinuationToken>first</NextContinuationToken>"},
		{"unexpected prefix", false, false, "<KeyCount>1</KeyCount>" + strings.Replace(contents, s3layout.ModeKey, "other", 1)},
		{"missing marker", true, true, versionRow},
		{"oversized marker", true, true, versionRow + "<NextKeyMarker>" + strings.Repeat("x", 8193) + "</NextKeyMarker>"},
		{"unexpected version key", true, false, strings.Replace(versionRow, s3layout.ModeKey, s3layout.ModeKey+"[minio_cache:v2,return:]", 1)},
		{"hidden delete", true, false, versionRow + "<DeleteMarker><Key>deleted</Key></DeleteMarker>"},
		{"hidden version", true, false, strings.Replace(versionRow, "true", "false", 1)},
		{"unversioned", true, false, strings.Replace(versionRow, "v+1", "null", 1)},
		{"duplicate", true, false, versionRow + versionRow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tag := "ListBucketResult"
			if tc.versions {
				tag = "ListVersionsResult"
			}
			cl := transportRemote(t, func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprintf(w, "<%s>%s<IsTruncated>%t</IsTruncated>%s</%s>", tag, bucketTag, tc.more, tc.body, tag)
			})
			items, err := cl.list(t.Context(), tc.versions)
			require.Error(t, err)
			assert.Nil(t, items)
		})
	}
}

func TestProtectionVersionFetch(t *testing.T) {
	t.Parallel()
	const expires = "2024-03-04T05:06:07Z" // Pinned reads remain useful after the policy expires.
	req := slot{3, `"abc"`, "v+1"}
	cl := transportRemote(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, req.ETag, r.Header.Get("If-Match"))
		assert.Equal(t, req.Version, r.URL.Query().Get("versionId"))
		w.Header().Set("ETag", req.ETag)
		w.Header().Set("x-amz-version-id", req.Version)
		w.Header().Set("x-amz-object-lock-mode", "COMPLIANCE")
		w.Header().Set("x-amz-object-lock-retain-until-date", expires)
		io.WriteString(w, "abc")
	})
	path := filepath.Join(t.TempDir(), "stage", s3layout.ModeKey)
	until, err := cl.fetch(t.Context(), s3layout.ModeKey, req, path)
	require.NoError(t, err)
	assert.Equal(t, expires, until.Format(time.RFC3339))
	file, err := safefileio.OpenCurrentUserFile(path)
	require.NoError(t, err)
	assert.NoError(t, safefileio.ValidatePrivateCurrentUserFile(file))
	data, err := io.ReadAll(file)
	assert.NoError(t, file.Close())
	require.NoError(t, err)
	assert.Equal(t, "abc", string(data))
	require.NoError(t, os.WriteFile(path, []byte("owned"), 0o600))
	_, err = cl.fetch(t.Context(), s3layout.ModeKey, req, path)
	require.Error(t, err)
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "owned", string(data))
}

func TestProtectionRefusesMismatchingObject(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"ETag", "x-amz-version-id", "x-amz-object-lock-mode", "x-amz-object-lock-retain-until-date", "Content-Length", "truncated"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			cl := transportRemote(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("ETag", `"abc"`)
				w.Header().Set("x-amz-version-id", "v1")
				w.Header().Set("x-amz-object-lock-mode", "COMPLIANCE")
				w.Header().Set("x-amz-object-lock-retain-until-date", "2030-03-04T05:06:07Z")
				switch field {
				case "Content-Length":
					io.WriteString(w, "abcd")
					return
				case "truncated":
					w.Header().Set("Content-Length", "3")
					io.WriteString(w, "ab")
					return
				default:
					w.Header().Del(field)
				}
				io.WriteString(w, "abc")
			})
			path := filepath.Join(t.TempDir(), "stage")
			_, err := cl.fetch(t.Context(), s3layout.ModeKey, slot{3, `"abc"`, "v1"}, path)
			require.Error(t, err)
			assert.NoFileExists(t, path)
		})
	}
}

func TestProtectionRefusesReplacementAndRedactsErrors(t *testing.T) {
	t.Parallel()
	cl := transportRemote(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "*", r.Header.Get("If-None-Match"))
		assert.Equal(t, "/test-archive/"+s3layout.ModeKey, r.URL.Path)
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, "abc", string(data))
		w.WriteHeader(http.StatusPreconditionFailed)
		io.WriteString(w, "<Error><Code>PreconditionFailed</Code><Message>private response</Message></Error>")
	})
	path := filepath.Join(t.TempDir(), "stage")
	file, err := safefileio.CreatePrivateFile(path)
	require.NoError(t, err)
	_, err = io.WriteString(file, "abc")
	assert.NoError(t, file.Close())
	require.NoError(t, err)
	err = cl.create(t.Context(), s3layout.ModeKey, path, 3)
	require.ErrorContains(t, err, "HTTP 412")
	assert.NotContains(t, err.Error(), "private")
}

func TestProtectionNoRedirectOrCanceledRequests(t *testing.T) {
	t.Parallel()
	cl := transportRemote(t, func(w http.ResponseWriter, req *http.Request) {
		assert.NotEqual(t, "/other", req.URL.Path)
		http.Redirect(w, req, "/other", http.StatusTemporaryRedirect)
	})
	_, err := cl.list(t.Context(), false)
	require.ErrorContains(t, err, "HTTP 307")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = cl.list(ctx, false)
	require.ErrorIs(t, err, context.Canceled)
}

func TestProtectionRecoveryRequiresVersionButNoRetentionGrant(t *testing.T) {
	t.Parallel()
	cl := transportRemote(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		switch id := r.URL.Query().Get("versionId"); id {
		case "v1":
			w.Header().Set("x-amz-version-id", id)
		case "wrong":
			w.Header().Set("x-amz-version-id", "v2")
		case "missing":
		default:
			assert.Fail(t, "unexpected version request", "%q", id)
		}
		io.WriteString(w, "abc")
	})
	path := filepath.Join(t.TempDir(), "recover")
	for _, id := range []string{"", "null", "wrong", "missing"} {
		err := cl.fetchRecovery(t.Context(), s3layout.ModeKey, slot{Version: id, Size: 3}, path)
		require.Error(t, err)
		assert.NoFileExists(t, path)
	}
	pin := slot{Version: "v1", Size: 3}
	_, err := cl.fetch(t.Context(), s3layout.ModeKey, pin, path)
	require.ErrorContains(t, err, "COMPLIANCE")
	require.NoError(t, cl.fetchRecovery(t.Context(), s3layout.ModeKey, pin, path))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "abc", string(data))
}
