package resilient

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheRevalidates(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{"X-Cache": "MISS"}}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)

	resp, body := doGet(t, hc, url)
	require.Equal(t, http.StatusOK, resp.StatusCode, "first")
	require.Equal(t, "hello", body, "first")
	require.False(t, FromCache(resp), "first")
	resp, body = doGet(t, hc, url)
	require.Equal(t, http.StatusOK, resp.StatusCode, "second")
	require.Equal(t, "hello", body, "second")
	require.True(t, FromCache(resp), "second")
	assert.Equal(t, `"v1"`, resp.Header.Get("ETag"))
	assert.Equal(t, "5", resp.Header.Get("Content-Length"))
	assert.Equal(t, int64(5), resp.ContentLength)
	assert.Equal(t, []string{"HIT"}, resp.Header.Values("X-Cache"))

	if assert.NotNil(t, resp.Request, "synthetic response must reference the caller's original request") {
		assert.Empty(t, resp.Request.Header.Get("If-None-Match"),
			"synthetic response must reference the caller's original request")
	}

	assert.Equal(t, []string{"", `"v1"`}, o.seen(), "If-None-Match seen")
	assert.Equal(t, 1, entryCount(cache))
}

func TestCacheWeakETag(t *testing.T) {
	o := &etagOrigin{etag: `W/"v1"`, body: "hello"}
	url := newOrigin(t, o)
	hc := cachingHTTPClient(NewMemoryCache(10))
	doGet(t, hc, url)
	resp, body := doGet(t, hc, url)
	require.True(t, FromCache(resp), "weak etag not served from cache")
	require.Equal(t, "hello", body)
	assert.Equal(t, `W/"v1"`, o.seen()[1], "If-None-Match")
}

func TestCacheRefreshesHeadersFrom304(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{"Cache-Control": "max-age=60"}}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url)
	o.set(func(o *etagOrigin) { o.headers["Cache-Control"] = "max-age=120" })

	resp, _ := doGet(t, hc, url)
	assert.Equal(t, "max-age=120", resp.Header.Get("Cache-Control"), "response Cache-Control")

	stored, ok := mustGet(t, cache, DefaultCacheKey(resp.Request))
	if assert.True(t, ok, "stored entry missing") {
		assert.Equal(t, "max-age=120", stored.Header.Get("Cache-Control"), "stored entry not refreshed")
	}
}

func TestCacheNotStored(t *testing.T) {
	testCases := []struct {
		name         string
		origin       *etagOrigin
		cacheOptions []CacheOption
	}{
		{name: "no etag", origin: &etagOrigin{body: "hello"}},
		{
			name:   "no-store",
			origin: &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{"Cache-Control": "private, no-store"}},
		},
		{name: "vary star", origin: &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{"Vary": "*"}}},
		{
			name:         "oversize",
			origin:       &etagOrigin{etag: `"v1"`, body: "hello"},
			cacheOptions: []CacheOption{WithMaxBodySize(3)},
		},
		{
			name:         "chunked-oversize",
			origin:       &etagOrigin{etag: `"v1"`, body: "hello", chunked: true},
			cacheOptions: []CacheOption{WithMaxBodySize(3)},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			url := newOrigin(t, tc.origin)
			cache := NewMemoryCache(10)

			hc := cachingHTTPClient(cache, tc.cacheOptions...)
			for range 2 {
				resp, body := doGet(t, hc, url)
				require.Equal(t, "hello", body)
				require.False(t, FromCache(resp))
			}

			assert.Empty(t, tc.origin.seen()[1], "second request sent If-None-Match")
			assert.Equal(t, 0, entryCount(cache))
		})
	}
}

func TestCacheChunkedWithinLimitIsStored(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello", chunked: true}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	doGet(t, cachingHTTPClient(cache, WithMaxBodySize(5)), url)
	require.Equal(t, 1, entryCount(cache))
}

func TestCachePartialReadNotStored(t *testing.T) {
	url := newOrigin(t, &etagOrigin{etag: `"v1"`, body: "hello"})
	cache := NewMemoryCache(10)
	resp, err := cachingHTTPClient(cache).Get(url)
	require.NoError(t, err)

	buf := make([]byte, 2)
	_, _ = io.ReadFull(resp.Body, buf)
	resp.Body.Close()
	require.Equal(t, 0, entryCount(cache), "partially read body was stored")
}

func TestCacheIgnoresNonGET(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)

	hc := cachingHTTPClient(cache)
	for range 2 {
		resp, err := hc.Post(url, "text/plain", strings.NewReader("x"))
		require.NoError(t, err)

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}

	require.Equal(t, 0, entryCount(cache), "POST participated in caching")
	require.Equal(t, []string{"", ""}, o.seen(), "POST participated in caching")
}

func TestCacheCallerValidatorsPassThrough(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	hc := cachingHTTPClient(NewMemoryCache(10))
	doGet(t, hc, url)

	resp, body := doGet(t, hc, url, "If-None-Match", `"v1"`)
	require.Equal(t, http.StatusNotModified, resp.StatusCode, "caller If-None-Match: want raw 304")
	require.Empty(t, body, "caller If-None-Match: want raw 304")
	require.False(t, FromCache(resp), "caller If-None-Match: want raw 304")
	resp, _ = doGet(t, hc, url, "If-Modified-Since", "Mon, 01 Jan 2024 00:00:00 GMT")
	require.Equal(t, http.StatusOK, resp.StatusCode, "caller If-Modified-Since")
	require.False(t, FromCache(resp), "caller If-Modified-Since")
	assert.Empty(t, o.seen()[2], "transport injected If-None-Match alongside caller's If-Modified-Since")
}

func TestCacheIdentityHeadersSeparateEntries(t *testing.T) {
	testCases := []struct {
		name         string
		firstHeader  []string
		secondHeader []string
	}{
		{
			name:         "Authorization",
			firstHeader:  []string{"Authorization", "Bearer alice"},
			secondHeader: []string{"Authorization", "Bearer bob"},
		},
		{name: "explicit and default Accept-Encoding", firstHeader: []string{"Accept-Encoding", "gzip"}},
		{
			name:         "Cookie",
			firstHeader:  []string{"Cookie", "session=alice"},
			secondHeader: []string{"Cookie", "session=bob"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &etagOrigin{etag: `"v1"`, body: "hello"}
			url := newOrigin(t, o)
			cache := NewMemoryCache(10)
			hc := cachingHTTPClient(cache)
			doGet(t, hc, url, tc.firstHeader...)
			resp, _ := doGet(t, hc, url, tc.secondHeader...)
			require.False(t, FromCache(resp), "identities shared an entry")
			require.Empty(t, o.seen()[1], "identities shared an entry")
			require.Equal(t, 2, entryCount(cache), "identities shared an entry")
		})
	}
}

func TestCacheErrorsDoNotFailRequests(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)

	hc := cachingHTTPClient(failingCache{})
	for range 2 {
		resp, body := doGet(t, hc, url)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "hello", body)
	}
}

func TestCacheDeletesStaleEntry(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url)
	o.set(func(o *etagOrigin) { o.etag, o.body = "", "new" })

	_, body := doGet(t, hc, url)
	require.Equal(t, "new", body)
	require.Equal(t, 0, entryCount(cache), "stale entry kept after 200 without ETag")
}

func TestCache304WithoutEntryPassesThrough(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotModified)
	}))
	defer srv.Close()

	resp, _ := doGet(t, cachingHTTPClient(NewMemoryCache(10)), srv.URL)
	require.Equal(t, http.StatusNotModified, resp.StatusCode, "want raw 304")
	require.False(t, FromCache(resp), "want raw 304")
}

func TestDefaultCacheKey(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://example.com/a?b=1", nil)
	base := "GET http://example.com/a?b=1"
	require.Equal(t, base, DefaultCacheKey(req))

	hashed := func(key, secret string) bool {
		return strings.HasPrefix(key, base+" h:") && len(key) == len(base+" h:")+64 && !strings.Contains(key, secret)
	}

	req.Header.Set("Accept-Encoding", "gzip")
	gz := DefaultCacheKey(req)
	require.True(t, hashed(gz, "gzip"), "key = %q, want a hashed header suffix", gz)
	req.Header.Del("Accept-Encoding")
	req.Header.Set("Authorization", "Bearer x")
	withX := DefaultCacheKey(req)
	require.True(t, hashed(withX, "Bearer"), "key = %q, want a hashed header suffix", withX)
	require.NotEqual(t, gz, withX)
	req.Header.Set("Authorization", "Bearer y")
	require.NotEqual(t, withX, DefaultCacheKey(req), "different Authorization values produced the same key")
}

func TestCustomCacheKeyFunc(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache, WithCacheKeyFunc(func(r *http.Request) string { return "custom " + r.URL.Path }))
	doGet(t, hc, url+"/a")
	resp, _ := doGet(t, hc, url+"/a")
	require.True(t, FromCache(resp))
	_, ok := mustGet(t, cache, "custom /a")
	require.True(t, ok, "custom key func not used")
}

func TestCacheEntryWithNilHeader(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	seedEntry(t, cache, url, DefaultCacheKey(req), &CachedResponse{ETag: `"v1"`, StatusCode: 200, Body: []byte("hello")})

	resp, body := doGet(t, cachingHTTPClient(cache), url)
	require.True(t, FromCache(resp))
	require.Equal(t, "hello", body)
}

func TestCacheLogsRedactCredentials(t *testing.T) {
	url := newOrigin(t, &etagOrigin{etag: `"v1"`, body: "hello"})

	var buf safeBuffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))
	hc := cachingHTTPClient(failingCache{}, WithCacheLogger(logger))
	doGet(t, hc, strings.Replace(url, "http://", "http://user:s3cret@", 1))
	hc.Transport.(*cacheTransport).wg.Wait()
	require.Contains(t, buf.String(), "etag cache", "want cache warnings")
	require.NotContains(t, buf.String(), "s3cret", "cache warnings must not contain the password")
}

func TestCacheDoesNotStoreUncacheableHeaders(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{
		"Proxy-Authenticate": "Basic",
		"X-Keep":             "yes",
	}}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url)
	resp, _ := doGet(t, hc, url)
	require.True(t, FromCache(resp), "expected cache hit")
	stored, _ := mustGet(t, cache, DefaultCacheKey(resp.Request))

	testCases := []struct {
		name   string
		header http.Header
	}{
		{name: "response", header: resp.Header},
		{name: "stored entry", header: stored.Header},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Empty(t, tc.header.Get("Proxy-Authenticate"), "Proxy-Authenticate must be dropped")
			assert.Equal(t, "yes", tc.header.Get("X-Keep"), "X-Keep must be kept")
		})
	}
}

func TestCacheStripsSetCookieFromPreexistingEntry(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	seedEntry(t, cache, url, DefaultCacheKey(req), &CachedResponse{
		ETag: `"v1"`, StatusCode: 200, Body: []byte("hello"),
		Header: http.Header{"Set-Cookie": {"session=old"}, "Connection": {"close"}},
	})
	resp, _ := doGet(t, cachingHTTPClient(cache), url)
	require.True(t, FromCache(resp), "want a hit")
	require.Empty(t, resp.Header.Get("Set-Cookie"))
	require.Empty(t, resp.Header.Get("Connection"))
}

func TestCacheDoesNotStoreCloseDelimitedBodies(t *testing.T) {
	testCases := []struct {
		name        string
		rawResponse string
	}{
		{name: "HTTP/1.1 truncated", rawResponse: "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nhel"},
		{name: "HTTP/1.0", rawResponse: "HTTP/1.0 200 OK\r\nETag: \"v1\"\r\n\r\nhello"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewMemoryCache(10)
			resp, _ := doGet(t, cachingHTTPClient(cache), rawServer(t, tc.rawResponse))
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, 0, entryCount(cache), "stored a body whose end can't be told apart from a dropped connection")
		})
	}
}

func TestCacheStoresTransparentlyDecompressedBodies(t *testing.T) {
	var gz bytes.Buffer

	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte("hello"))
	zw.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gz.Bytes())
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	resp, _ := doGet(t, hc, srv.URL)
	require.True(t, resp.Uncompressed, "test setup: want transparent gzip")
	require.Equal(t, int64(-1), resp.ContentLength, "test setup: want transparent gzip")
	resp, body := doGet(t, hc, srv.URL)
	require.True(t, FromCache(resp), "decompressed bodies are length-checked by gzip and should be cached")
	require.Equal(t, "hello", body)
}

func TestDefaultCacheKeyIgnoresFragment(t *testing.T) {
	plain, err := http.NewRequest(http.MethodGet, "http://example.com/a?b=1", nil)
	require.NoError(t, err)
	withFragment, err := http.NewRequest(http.MethodGet, "http://example.com/a?b=1#section-2", nil)
	require.NoError(t, err)
	require.Equal(t, DefaultCacheKey(plain), DefaultCacheKey(withFragment))
	assert.Equal(t, "section-2", withFragment.URL.Fragment, "DefaultCacheKey modified the request URL")
}

func TestCacheSharesEntryAcrossFragments(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url+"/page#intro")
	resp, body := doGet(t, hc, url+"/page#details")
	require.True(t, FromCache(resp), "want one shared entry")
	require.Equal(t, "hello", body)
	require.Equal(t, 1, entryCount(cache), "want one shared entry")
}

func TestCacheServesByteRangeFromCache(t *testing.T) {
	testCases := []struct {
		name                 string
		rangeHeader          string
		expectedBody         string
		expectedContentRange string
	}{
		{name: "bytes=0-4", rangeHeader: "bytes=0-4", expectedBody: "hello", expectedContentRange: "bytes 0-4/11"},
		{name: "bytes=6-", rangeHeader: "bytes=6-", expectedBody: "world", expectedContentRange: "bytes 6-10/11"},
		{name: "bytes=-5", rangeHeader: "bytes=-5", expectedBody: "world", expectedContentRange: "bytes 6-10/11"},
		{name: "bytes=6-100", rangeHeader: "bytes=6-100", expectedBody: "world", expectedContentRange: "bytes 6-10/11"},
		{name: "Bytes = 0-0", rangeHeader: "Bytes = 0-0", expectedBody: "h", expectedContentRange: "bytes 0-0/11"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &rangeOrigin{etag: `"v1"`, body: "hello world"}
			url := newOriginHandler(t, o)
			hc := cachingHTTPClient(NewMemoryCache(10))
			doGet(t, hc, url)

			resp, body := doGet(t, hc, url, "Range", tc.rangeHeader)
			require.Equal(t, http.StatusPartialContent, resp.StatusCode)
			require.Equal(t, tc.expectedBody, body)
			require.True(t, FromCache(resp), "want the 206 from cache")
			assert.Equal(t, tc.expectedContentRange, resp.Header.Get("Content-Range"))
			assert.Equal(t, int64(len(tc.expectedBody)), resp.ContentLength)
			assert.Equal(t, strconv.Itoa(len(tc.expectedBody)), resp.Header.Get("Content-Length"))
			assert.Equal(t, `"v1"`, o.seen()[1], "If-None-Match: want the cached ETag")
		})
	}
}

func TestCacheRangeBypassesWhenNotServable(t *testing.T) {
	testCases := []struct {
		name        string
		etag        string
		rangeHeader string
	}{
		{name: "multiple ranges", etag: `"v1"`, rangeHeader: "bytes=0-1,3-4"},
		{name: "unsatisfiable", etag: `"v1"`, rangeHeader: "bytes=50-"},
		{name: "other unit", etag: `"v1"`, rangeHeader: "items=0-1"},
		{name: "malformed", etag: `"v1"`, rangeHeader: "bytes=+1-2"},
		{name: "weak etag", etag: `W/"v1"`, rangeHeader: "bytes=0-4"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &rangeOrigin{etag: tc.etag, body: "hello world"}
			url := newOriginHandler(t, o)
			hc := cachingHTTPClient(NewMemoryCache(10))
			doGet(t, hc, url)

			resp, _ := doGet(t, hc, url, "Range", tc.rangeHeader)
			require.False(t, FromCache(resp), "want the request sent to the server untouched")
			require.Empty(t, o.seen()[1], "want the request sent to the server untouched")
		})
	}
}

func TestCacheDeletesEntryWhenRangeRevalidationFails(t *testing.T) {
	o := &rangeOrigin{etag: `"v1"`, body: "hello world"}
	url := newOriginHandler(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url)
	o.mu.Lock()
	o.etag, o.body = `"v2"`, "HELLO WORLD"
	o.mu.Unlock()

	resp, body := doGet(t, hc, url, "Range", "bytes=0-4")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode, "want the server's fresh 206")
	require.Equal(t, "HELLO", body, "want the server's fresh 206")
	require.False(t, FromCache(resp), "want the server's fresh 206")
	assert.Equal(t, 0, entryCount(cache), "stale entry kept after the server answered our If-None-Match with a 206")
}

func TestCacheRangeResponsesAreNotStored(t *testing.T) {
	o := &rangeOrigin{etag: `"v1"`, body: "hello world"}
	cache := NewMemoryCache(10)
	resp, _ := doGet(t, cachingHTTPClient(cache), newOriginHandler(t, o), "Range", "bytes=0-4")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, 0, entryCount(cache), "want a 206 that is not stored")
}

func TestCacheCallerPreconditionsPassThrough(t *testing.T) {
	testCases := []struct {
		name   string
		header []string
	}{
		{name: "If-Match", header: []string{"If-Match", `"v1"`}},
		{name: "If-Unmodified-Since", header: []string{"If-Unmodified-Since", "Mon, 01 Jan 2024 00:00:00 GMT"}},
		{name: "If-Range", header: []string{"If-Range", `"v1"`, "Range", "bytes=0-4"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &rangeOrigin{etag: `"v1"`, body: "hello world"}
			url := newOriginHandler(t, o)
			hc := cachingHTTPClient(NewMemoryCache(10))
			doGet(t, hc, url)
			resp, _ := doGet(t, hc, url, tc.header...)
			require.False(t, FromCache(resp), "caller's %s must pass through untouched", tc.name)
			require.Empty(t, o.seen()[1], "caller's %s must pass through untouched", tc.name)
		})
	}
}

func TestNewCacheTransportNilCacheReturnsNext(t *testing.T) {
	next := http.DefaultTransport
	require.Same(t, next, NewCacheTransport(next, nil), "want next unchanged")
}

func TestCacheHitKeepsUncompressed(t *testing.T) {
	var gz bytes.Buffer

	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte("hello"))
	zw.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gz.Bytes())
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, srv.URL)

	resp, body := doGet(t, hc, srv.URL)
	require.True(t, FromCache(resp), "want a hit")
	require.Equal(t, "hello", body)
	require.True(t, resp.Uncompressed, "want a hit that still reports the body was decompressed")
	resp, _ = doGet(t, hc, srv.URL, "Range", "bytes=0-1")
	assert.Equal(t, http.StatusPartialContent, resp.StatusCode, "206 hit")
	assert.True(t, resp.Uncompressed, "206 hit")

	plain := newOrigin(t, &etagOrigin{etag: `"v1"`, body: "hello"})
	doGet(t, hc, plain)
	resp, _ = doGet(t, hc, plain)
	assert.True(t, FromCache(resp), "uncompressed origin: want a hit")
	assert.False(t, resp.Uncompressed, "uncompressed origin")
}

func TestCacheHitDatesResponseWhen304HasNoDate(t *testing.T) {
	const stale = "Mon, 01 Jan 2024 00:00:00 GMT"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			w.Header()["Date"] = nil
			w.WriteHeader(http.StatusNotModified)

			return
		}

		w.Header().Set("Date", stale)
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, srv.URL)

	before := time.Now().Add(-2 * time.Second)
	resp, _ := doGet(t, hc, srv.URL)
	stored, _ := mustGet(t, cache, DefaultCacheKey(resp.Request))

	testCases := []struct {
		name   string
		header http.Header
	}{
		{name: "response", header: resp.Header},
		{name: "stored entry", header: stored.Header},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			date, err := http.ParseTime(tc.header.Get("Date"))
			if assert.NoError(t, err, "Date = %q", tc.header.Get("Date")) {
				assert.False(t, date.Before(before), "Date = %q, want roughly now (not the stale %s)",
					tc.header.Get("Date"), stale)
			}
		})
	}
}

func TestCacheDoesNotReplayStaleRateLimitHeaders(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello", headers: map[string]string{
		"RateLimit-Remaining":   "10",
		"RateLimit-Reset":       "30",
		"X-RateLimit-Remaining": "10",
		"Retry-After":           "5",
	}}
	url := newOrigin(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	doGet(t, hc, url)

	stored, _ := mustGet(t, cache, DefaultCacheKey(getReq(t, url)))
	for _, h := range []string{"RateLimit-Remaining", "RateLimit-Reset", "X-RateLimit-Remaining", "Retry-After"} {
		assert.Empty(t, stored.Header.Get(h), "stored entry kept volatile header %s", h)
	}

	o.set(func(o *etagOrigin) {
		o.headers = map[string]string{"RateLimit-Remaining": "9", "RateLimit-Reset": "29"}
	})

	resp, _ := doGet(t, hc, url)
	require.True(t, FromCache(resp), "want a hit")
	require.Equal(t, "9", resp.Header.Get("RateLimit-Remaining"), "want the 304's fresh RateLimit values")
	require.Equal(t, "29", resp.Header.Get("RateLimit-Reset"), "want the 304's fresh RateLimit values")

	o.set(func(o *etagOrigin) { o.headers = map[string]string{} })

	resp, _ = doGet(t, hc, url)
	require.True(t, FromCache(resp), "want a hit")
	require.Empty(t, resp.Header.Get("RateLimit-Remaining"), "stale rate-limit values replayed")
	require.Empty(t, resp.Header.Get("X-RateLimit-Remaining"), "stale rate-limit values replayed")
}

func TestIsRateLimitHeader(t *testing.T) {
	testCases := []struct {
		name              string
		headerName        string
		expectedRateLimit bool
	}{
		{name: "RateLimit", headerName: "RateLimit", expectedRateLimit: true},
		{name: "Ratelimit-Policy", headerName: "Ratelimit-Policy", expectedRateLimit: true},
		{name: "RATELIMIT-RESET", headerName: "RATELIMIT-RESET", expectedRateLimit: true},
		{name: "X-RateLimit-Remaining", headerName: "X-RateLimit-Remaining", expectedRateLimit: true},
		{name: "X-Rate-Limit-Reset", headerName: "X-Rate-Limit-Reset", expectedRateLimit: true},
		{name: "Retry-After", headerName: "Retry-After", expectedRateLimit: true},
		{name: "Ratelimited", headerName: "Ratelimited", expectedRateLimit: false},
		{name: "X-Ratelimiter", headerName: "X-Ratelimiter", expectedRateLimit: false},
		{name: "Content-Type", headerName: "Content-Type", expectedRateLimit: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedRateLimit, isRateLimitHeader(tc.headerName))
		})
	}
}

func TestCacheServesSetCookieFrom304(t *testing.T) {
	o := &cookieOrigin{}
	url := newOriginHandler(t, o)
	cache := NewMemoryCache(10)
	hc := cachingHTTPClient(cache)
	resp, _ := doGet(t, hc, url)
	require.False(t, FromCache(resp), "test setup: first GET should reach the origin")

	o.setCookies("a=2", "b=2")

	resp, body := doGet(t, hc, url)
	require.True(t, FromCache(resp), "want the revalidated 200 from cache")
	require.Equal(t, http.StatusOK, resp.StatusCode, "want the revalidated 200 from cache")
	require.Equal(t, "hello", body, "want the revalidated 200 from cache")
	assert.Equal(t, []string{"a=2", "b=2"}, resp.Header.Values("Set-Cookie"), "want the validating 304's Set-Cookie")
	assert.Len(t, resp.Cookies(), 2, "want 2 cookies for the jar")
	stored, _ := mustGet(t, cache, DefaultCacheKey(resp.Request))
	assert.Empty(t, stored.Header.Values("Set-Cookie"), "stored entry Set-Cookie: want none (never stored)")

	o.setCookies("c=3")

	resp, _ = doGet(t, hc, url)
	assert.Equal(t, []string{"c=3"}, resp.Header.Values("Set-Cookie"), "want only this 304's, nothing carried over")

	o.setCookies()

	resp, _ = doGet(t, hc, url)
	assert.True(t, FromCache(resp), "want a hit")
	assert.Empty(t, resp.Header.Values("Set-Cookie"), "a 304 without Set-Cookie must serve none")
}

func TestCacheServesSetCookieFrom304OnRange(t *testing.T) {
	o := &rangeOrigin{etag: `"v1"`, body: "hello world"}
	url := newOriginHandler(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") != "" {
			w.Header().Add("Set-Cookie", "a=2")
		}

		o.ServeHTTP(w, r)
	}))
	hc := cachingHTTPClient(NewMemoryCache(10))
	doGet(t, hc, url)

	resp, body := doGet(t, hc, url, "Range", "bytes=0-4")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, "hello", body)
	require.True(t, FromCache(resp), "want the 206 from cache")
	assert.Equal(t, []string{"a=2"}, resp.Header.Values("Set-Cookie"), "want the validating 304's Set-Cookie")
}

func TestCache304SetCookieReplacesStoredOne(t *testing.T) {
	o := &cookieOrigin{cookies: []string{"a=new"}}
	url := newOriginHandler(t, o)
	cache := NewMemoryCache(10)
	seedEntry(t, cache, url, DefaultCacheKey(getReq(t, url)), &CachedResponse{
		ETag: `"v1"`, StatusCode: 200, Body: []byte("hello"),
		Header: http.Header{"Set-Cookie": {"a=old"}},
	})
	resp, _ := doGet(t, cachingHTTPClient(cache), url)
	require.True(t, FromCache(resp), "want a hit")
	require.Equal(t, []string{"a=new"}, resp.Header.Values("Set-Cookie"), "want only the 304's, never the stored one")
}

func TestCacheCanonicalizesExchangeHeadersFrom304(t *testing.T) {
	const url = "http://origin.test/"

	cache := NewMemoryCache(10)
	seedEntry(t, cache, url, DefaultCacheKey(getReq(t, url)), &CachedResponse{
		ETag: `"v1"`, StatusCode: 200, Body: []byte("hello"), Header: http.Header{},
	})

	next := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotModified, Status: "304 Not Modified",
			ProtoMajor: 1, ProtoMinor: 1,
			Header: http.Header{
				"ETag":                  {`"v1"`},
				"set-cookie":            {"a=2"},
				"x-ratelimit-remaining": {"9"},
			},
			Body: http.NoBody,
		}, nil
	})
	resp, _ := doGet(t, &http.Client{Transport: NewCacheTransport(next, cache)}, url)
	require.True(t, FromCache(resp), "test setup: want the entry served after the 304")
	assert.Equal(t, []string{"a=2"}, resp.Header.Values("Set-Cookie"), "want Set-Cookie under the canonical key")
	assert.Len(t, resp.Cookies(), 1)
	assert.Equal(t, "9", resp.Header.Get("X-Ratelimit-Remaining"), "want the 304's value under the canonical key")
}

func TestIsExchangeHeader(t *testing.T) {
	testCases := []struct {
		name             string
		headerName       string
		expectedExchange bool
	}{
		{name: "Set-Cookie", headerName: "Set-Cookie", expectedExchange: true},
		{name: "set-cookie", headerName: "set-cookie", expectedExchange: true},
		{name: "SET-COOKIE", headerName: "SET-COOKIE", expectedExchange: true},
		{name: "RateLimit-Remaining", headerName: "RateLimit-Remaining", expectedExchange: true},
		{name: "Retry-After", headerName: "Retry-After", expectedExchange: true},
		{name: "x-ratelimit-reset", headerName: "x-ratelimit-reset", expectedExchange: true},
		{name: "Set-Cookie2", headerName: "Set-Cookie2", expectedExchange: false},
		{name: "Cookie", headerName: "Cookie", expectedExchange: false},
		{name: "ETag", headerName: "ETag", expectedExchange: false},
		{name: "Cache-Control", headerName: "Cache-Control", expectedExchange: false},
		{name: "Content-Type", headerName: "Content-Type", expectedExchange: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedExchange, isExchangeHeader(tc.headerName))
		})
	}
}

type cookieOrigin struct {
	mu      sync.Mutex
	cookies []string
}

func (o *cookieOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	cs := slices.Clone(o.cookies)
	o.mu.Unlock()

	for _, c := range cs {
		w.Header().Add("Set-Cookie", c)
	}

	w.Header().Set("ETag", `"v1"`)

	if r.Header.Get("If-None-Match") == `"v1"` {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	_, _ = io.WriteString(w, "hello")
}

func (o *cookieOrigin) setCookies(cs ...string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.cookies = cs
}

type etagOrigin struct {
	mu      sync.Mutex
	etag    string
	body    string
	headers map[string]string
	chunked bool
	inm     []string
}

func (o *etagOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()

	inm := r.Header.Get("If-None-Match")

	o.inm = append(o.inm, inm)
	for k, v := range o.headers {
		w.Header().Set(k, v)
	}

	if o.etag != "" {
		w.Header().Set("ETag", o.etag)
	}

	if inm != "" && inm == o.etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	if o.chunked {
		w.(http.Flusher).Flush()
	}

	_, _ = io.WriteString(w, o.body)
}

func (o *etagOrigin) seen() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return slices.Clone(o.inm)
}

func (o *etagOrigin) set(f func(o *etagOrigin)) {
	o.mu.Lock()
	defer o.mu.Unlock()

	f(o)
}

type failingCache struct{}

func (failingCache) Delete(context.Context, string) error { return errors.New("boom") }

func (failingCache) Get(context.Context, string) (*CachedResponse, bool, error) {
	return nil, false, errors.New("boom")
}

func (failingCache) Set(context.Context, string, *CachedResponse) error { return errors.New("boom") }

type rangeOrigin struct {
	mu   sync.Mutex
	etag string
	body string
	inm  []string
}

func (o *rangeOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	o.inm = append(o.inm, r.Header.Get("If-None-Match"))
	etag, body := o.etag, o.body
	o.mu.Unlock()
	w.Header().Set("ETag", etag)
	http.ServeContent(w, r, "", time.Time{}, strings.NewReader(body))
}

func (o *rangeOrigin) seen() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return slices.Clone(o.inm)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func cachingHTTPClient(cache Cache, opts ...CacheOption) *http.Client {
	return &http.Client{Transport: NewCacheTransport(nil, cache, opts...)}
}

func doGet(t *testing.T, hc *http.Client, url string, header ...string) (*http.Response, string) {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)

	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}

	resp, err := hc.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp, string(b)
}

func newOrigin(t *testing.T, o *etagOrigin) string {
	t.Helper()

	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)

	return srv.URL
}

func newOriginHandler(t *testing.T, h http.Handler) string {
	t.Helper()

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	return srv.URL
}

func rawServer(t *testing.T, raw string) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if !assert.NoError(t, err) {
			return
		}
		defer conn.Close()

		_, _ = buf.WriteString(raw)
		buf.Flush()
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}
