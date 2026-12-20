package resilient

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultCacheKeyHost(t *testing.T) {
	a := getReq(t, "http://10.0.0.5/config")
	a.Host = "a.example.com"
	b := getReq(t, "http://10.0.0.5/config")
	b.Host = "b.example.com"
	require.NotEqual(t, DefaultCacheKey(a), DefaultCacheKey(b), "Host a and Host b share a key")
	same := getReq(t, "http://10.0.0.5/config")
	unset := getReq(t, "http://10.0.0.5/config")
	unset.Host = ""

	const want = "GET http://10.0.0.5/config"
	require.Equal(t, want, DefaultCacheKey(same), "a Host that doesn't override the URL")
	require.Equal(t, want, DefaultCacheKey(unset), "an empty Host")
}

func TestDefaultCacheKeyHeaders(t *testing.T) {
	const base = "GET http://example.com/me"

	key := func(h http.Header) string {
		req := getReq(t, "http://example.com/me")
		req.Header = h

		return DefaultCacheKey(req)
	}
	alice := key(http.Header{"X-Api-Key": {"alice-key"}})
	require.NotEqual(t, alice, key(http.Header{"X-Api-Key": {"bob-key"}}), "different X-API-Key values share a key")
	require.True(t, strings.HasPrefix(alice, base+" h:"), "key = %q, want prefix %q", alice, base+" h:")
	require.Len(t, alice, len(base+" h:")+64, "want a hex SHA-256 after the prefix")
	require.NotContains(t, alice, "alice", "the key must not contain the header value")

	raw := http.Header{"authorization": {"Bearer alice"}}
	got := key(raw)
	require.Equal(t, key(http.Header{"Authorization": {"Bearer alice"}}), got,
		"a non-canonical Authorization must key like the canonical one")
	require.NotEqual(t, key(http.Header{"authorization": {"Bearer bob"}}), got)
	require.NotEqual(t, base, got)
	require.Equal(t, http.Header{"authorization": {"Bearer alice"}}, raw, "DefaultCacheKey modified the header map")

	for _, name := range []string{
		"If-None-Match", "If-Modified-Since", "If-Match", "If-Unmodified-Since", "If-Range", "Range",
		"Cache-Control", "Pragma", "Traceparent", "tracestate", "Baggage", "Sentry-Trace", "B3",
		"X-B3-Traceid", "X-Datadog-Trace-Id", "X-Amzn-Trace-Id", "X-Cloud-Trace-Context",
		"Uber-Trace-Id", "X-Request-Id", "x-correlation-id", "Idempotency-Key",
	} {
		assert.Equal(t, base, key(http.Header{name: {"v"}}), "%s changed the key", name)
		assert.Equal(t, alice, key(http.Header{name: {"v"}, "X-Api-Key": {"alice-key"}}),
			"%s changed a keyed request's key", name)
	}

	assert.Equal(t, base, key(http.Header{"X-Empty": nil}), "a header with no values changed the key")

	distinct := []http.Header{
		{"X": {"a", "b"}},
		{"X": {"a,b"}},
		{"X": {"a", ""}},
		{"X": {"a,"}},
		{"Ab": {"c"}},
		{"A": {"bc"}},
		{"A": {"b"}, "C": {"d"}},
		{"A": {"b", "d"}},
		{"Accept-Encoding": {"gzip"}},
		{"Cookie": {"session=alice"}},
	}
	seen := map[string]int{}

	for i, h := range distinct {
		k := key(h)
		j, dup := seen[k]
		assert.False(t, dup, "headers %v and %v share key %q", distinct[j], h, k)
		seen[k] = i
	}
}

func TestCacheHostNotShared(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "max-age=60")
		_, _ = io.WriteString(w, "tenant="+r.Host)
	}))
	t.Cleanup(srv.Close)

	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
	get := func(host string) (string, string) {
		t.Helper()

		req, err := NewRequest(http.MethodGet, srv.URL+"/config", nil)
		require.NoError(t, err)

		req.Host = host
		resp, err := c.DoRequest(req)
		require.NoError(t, err)

		defer resp.Body.Close()

		b, _ := io.ReadAll(resp.Body)

		return string(b), resp.Header.Get(HeaderXCache)
	}
	get("a.example.com")
	body, xc := get("b.example.com")
	require.Equal(t, "tenant=b.example.com", body, "Host b wants its own response")
	require.Empty(t, xc, "Host b X-Cache")
	body, xc = get("a.example.com")
	require.Equal(t, "tenant=a.example.com", body, "Host a wants its cached response")
	require.Equal(t, "HIT", xc, "Host a X-Cache")
}

func TestCacheAPIKeyNotSharedLastModified(t *testing.T) {
	o := &identityOrigin{
		idHeader: "X-Api-Key",
		docs:     map[string]identityDoc{"alice-key": aliceDoc, "bob-key": bobDoc},
		header:   map[string]string{"Cache-Control": "private"},
	}
	url := newIdentityOrigin(t, o) + "/me"
	c := fastClient(WithETagCache(NewMemoryCache(10)))
	getAs(t, c, url, "X-API-Key", "alice-key")
	body, xc := getAs(t, c, url, "X-API-Key", "bob-key")
	require.Equal(t, bobDoc.body, body, "bob wants his own document")
	require.Empty(t, xc, "bob's X-Cache")

	for _, s := range o.requests() {
		if s.who == "bob-key" {
			require.Empty(t, s.ims, "bob's request carried If-Modified-Since from alice's entry")
		}
	}
}

func TestCacheAPIKeyNotSharedFresh(t *testing.T) {
	o := &identityOrigin{
		idHeader: "X-Api-Key",
		docs:     map[string]identityDoc{"alice-key": aliceDoc, "bob-key": bobDoc},
		header:   map[string]string{"Cache-Control": "private, max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/me"
	shared := NewMemoryCache(10)
	alice := fastClient(WithHeader("X-API-Key", "alice-key"), WithETagCache(shared, WithFreshness()))
	bob := fastClient(WithHeader("X-API-Key", "bob-key"), WithETagCache(shared, WithFreshness()))

	getAs(t, alice, url)
	body, xc := getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob wants his own document")
	require.Empty(t, xc, "bob's X-Cache")
	body, xc = getAs(t, alice, url)
	require.Equal(t, aliceDoc.body, body, "alice wants her cached document")
	require.Equal(t, "HIT", xc, "alice's X-Cache")
}

func TestCacheExcludedHeadersStillShareEntry(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "max-age=60")
		_, _ = io.WriteString(w, "shared")
	}))
	t.Cleanup(srv.Close)

	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
	getAs(t, c, srv.URL, "X-Request-Id", "1", "Traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	body, xc := getAs(t, c, srv.URL,
		"X-Request-Id", "2", "Traceparent", "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01")
	require.Equal(t, "shared", body)
	require.Equal(t, "HIT", xc, "requests differing only in tracing IDs must share an entry")
}

func TestCacheGetWithBodyBypasses(t *testing.T) {
	var (
		mu  sync.Mutex
		inm []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()

		inm = append(inm, r.Header.Get("If-None-Match"))
		mu.Unlock()
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", `"same"`)
		_, _ = io.WriteString(w, "results-for:"+string(b))
	}))
	t.Cleanup(srv.Close)

	cache := NewMemoryCache(10)
	c := fastClient(WithETagCache(cache, WithFreshness()))
	search := func(q string) (string, string) {
		t.Helper()

		req, err := NewRequest(http.MethodGet, srv.URL+"/_search", q)
		require.NoError(t, err)
		resp, err := c.DoRequest(req)
		require.NoError(t, err)

		defer resp.Body.Close()

		b, _ := io.ReadAll(resp.Body)

		return string(b), resp.Header.Get(HeaderXCache)
	}
	search(`{"q":"alice"}`)
	body, xc := search(`{"q":"bob"}`)
	require.Equal(t, `results-for:{"q":"bob"}`, body, "bob's search")
	require.Empty(t, xc, "bob's search X-Cache")
	mu.Lock()
	defer mu.Unlock()

	require.Equal(t, []string{"", ""}, inm, "want 2 unconditional requests")
	require.Zero(t, entryCount(cache), "want nothing stored")
}

func TestCacheGetWithoutBodyStillCached(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "max-age=60")
		_, _ = io.WriteString(w, "all results")
	}))
	t.Cleanup(srv.Close)

	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
	getAs(t, c, srv.URL+"/_search")
	body, xc := getAs(t, c, srv.URL+"/_search")
	require.Equal(t, "all results", body)
	require.Equal(t, "HIT", xc)
}

func TestCacheNoBodyGetStillCached(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)
	hc := cachingHTTPClient(NewMemoryCache(10))

	for i := range 2 {
		req, _ := http.NewRequest(http.MethodGet, url, http.NoBody)
		resp, err := hc.Do(req)
		require.NoError(t, err)

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if i == 1 {
			require.True(t, FromCache(resp), "a GET with http.NoBody was not served from the cache")
		}
	}
}

func TestCacheCredentialsBelowCacheNotShared(t *testing.T) {
	openMemory := func(*testing.T) (Cache, Cache) {
		c := NewMemoryCache(10)
		return c, c
	}
	openRedis := func(*testing.T) (Cache, Cache) {
		fr := newFakeRedis()
		return NewRedisCache(fr), NewRedisCache(fr)
	}
	openDisk := func(t *testing.T) (Cache, Cache) {
		dir := t.TempDir()
		a, err := NewDiskCache(dir, 0)
		require.NoError(t, err)
		b, err := NewDiskCache(dir, 0)
		require.NoError(t, err)

		return a, b
	}

	testCases := []struct {
		name       string
		openCaches func(t *testing.T) (Cache, Cache)
		vary       string
	}{
		{name: "memory/vary=", openCaches: openMemory, vary: ""},
		{name: "memory/vary=Authorization", openCaches: openMemory, vary: "Authorization"},
		{name: "redis/vary=", openCaches: openRedis, vary: ""},
		{name: "redis/vary=Authorization", openCaches: openRedis, vary: "Authorization"},
		{name: "disk/vary=", openCaches: openDisk, vary: ""},
		{name: "disk/vary=Authorization", openCaches: openDisk, vary: "Authorization"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			header := map[string]string{"Cache-Control": "private, max-age=60"}
			if tc.vary != "" {
				header["Vary"] = tc.vary
			}

			o := &identityOrigin{
				idHeader: "Authorization",
				docs:     map[string]identityDoc{"Bearer alice": aliceDoc, "Bearer bob": bobDoc},
				header:   header,
			}
			url := newIdentityOrigin(t, o) + "/me"
			cacheA, cacheB := tc.openCaches(t)
			alice := clientBelow(setBelow{name: "Authorization", value: "Bearer alice"},
				WithETagCache(cacheA, WithFreshness()))
			bob := clientBelow(setBelow{name: "Authorization", value: "Bearer bob"}, WithETagCache(cacheB, WithFreshness()))
			body, _ := getAs(t, alice, url)
			require.Equal(t, aliceDoc.body, body, "alice")
			body, xc := getAs(t, bob, url)
			require.Equal(t, bobDoc.body, body, "bob wants his own document")
			require.Empty(t, xc, "bob's X-Cache")
		})
	}
}

func TestCacheCredentialsBelowCache304Resent(t *testing.T) {
	o := &identityOrigin{idHeader: "Authorization", docs: map[string]identityDoc{"": anonDoc, "Bearer bob": bobDoc}}
	url := newIdentityOrigin(t, o) + "/page"
	shared := NewMemoryCache(10)
	anon := fastClient(WithETagCache(shared))
	bob := clientBelow(setBelow{name: "Authorization", value: "Bearer bob"}, WithETagCache(shared))

	getAs(t, anon, url)

	lm := anonDoc.mod.Format(http.TimeFormat)

	body, xc := getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob wants his own document")
	require.Empty(t, xc, "bob's X-Cache")

	want := append(make([]identitySeen, 0, 4), identitySeen{"", ""}, identitySeen{"Bearer bob", lm}, identitySeen{"Bearer bob", ""})
	require.Equal(t, want, o.requests(), "the 304 must be discarded and the request re-sent")

	body, xc = getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob's second GET")
	require.Empty(t, xc, "bob's second GET X-Cache")

	want = append(want, identitySeen{"Bearer bob", ""})
	require.Equal(t, want, o.requests(), "once disabled the cache must pass requests through")
	body, xc = getAs(t, anon, url)
	require.Equal(t, anonDoc.body, body, "anonymous client wants its own cached page")
	require.Equal(t, "HIT", xc, "anonymous client X-Cache")
}

func TestCacheCredentialsBelowCacheWarnsOnce(t *testing.T) {
	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"Bearer bob": bobDoc},
		header:   map[string]string{"Cache-Control": "private, max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/me"

	var logs lockedBuffer

	bob := clientBelow(setBelow{name: "Authorization", value: "Bearer bob"},
		WithLogger(slog.New(slog.NewTextHandler(&logs, nil))), WithETagCache(NewMemoryCache(10), WithFreshness()))
	getAs(t, bob, url)
	getAs(t, bob, url)

	out := logs.String()
	require.Equal(t, 1, strings.Count(out, "cache disabled"), "log = %q; want exactly one warning", out)
	require.Contains(t, out, "Middleware")
	require.Contains(t, out, "WithCacheKeyFunc")
	require.NotContains(t, out, "Bearer", "the warning must not contain credentials")
	require.Len(t, o.requests(), 2, "origin requests for 2 GETs (nothing cached)")
}

func TestCacheMiddlewareCredentialsStillCached(t *testing.T) {
	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"Bearer alice": aliceDoc, "Bearer bob": bobDoc},
		header:   map[string]string{"Cache-Control": "private, max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/me"
	shared := NewMemoryCache(10)
	alice := fastClient(WithMiddleware(BearerAuth(staticToken("alice"))), WithETagCache(shared, WithFreshness()))
	bob := fastClient(WithMiddleware(BearerAuth(staticToken("bob"))), WithETagCache(shared, WithFreshness()))

	getAs(t, alice, url)
	body, xc := getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob")
	require.Empty(t, xc, "bob's X-Cache")
	body, xc = getAs(t, alice, url)
	require.Equal(t, aliceDoc.body, body, "alice wants her cached document")
	require.Equal(t, "HIT", xc, "alice's X-Cache")
	body, xc = getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob wants his cached document")
	require.Equal(t, "HIT", xc, "bob's X-Cache")
}

func TestCacheTracingHeaderBelowCacheStillCached(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)

	var logs lockedBuffer

	c := clientBelow(setBelow{name: "Traceparent", value: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
		WithLogger(slog.New(slog.NewTextHandler(&logs, nil))), WithETagCache(NewMemoryCache(10)))
	for i := range 3 {
		body, xc := getAs(t, c, url)
		require.Equal(t, "hello", body, "GET %d", i)

		if i > 0 {
			require.Equal(t, "HIT", xc, "GET %d: want a 304-validated HIT", i)
		}
	}

	require.NotContains(t, logs.String(), "cache disabled", "a transport adding only a tracing header disabled the cache")
}

func TestCacheCustomKeyIgnoresOwnConditionals(t *testing.T) {
	keyAll := func(r *http.Request) string {
		h := r.Header.Clone()
		h.Del("Traceparent")

		return coalesceKey(&http.Request{Method: r.Method, URL: r.URL, Host: r.Host, Header: h})
	}
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)

	c := clientBelow(setBelow{name: "Traceparent", value: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
		WithETagCache(NewMemoryCache(10), WithCacheKeyFunc(keyAll)))
	for i := range 3 {
		body, xc := getAs(t, c, url)
		require.Equal(t, "hello", body, "GET %d", i)

		if i > 0 {
			require.Equal(t, "HIT", xc, "GET %d: want a 304-validated HIT", i)
		}
	}
}

func TestCacheCredentialsBelowCacheConcurrent(t *testing.T) {
	credentialsBelowConcurrently(t)
}

func TestCacheCredentialsBelowCacheBackgroundRevalidation(t *testing.T) {
	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"": anonDoc, "Bearer bob": bobDoc},
		header:   map[string]string{"Cache-Control": "max-age=0, stale-while-revalidate=60"},
	}
	url := newIdentityOrigin(t, o) + "/page"
	shared := NewMemoryCache(10)
	doGet(t, &http.Client{Transport: NewCacheTransport(nil, shared, WithStaleWhileRevalidate(0))}, url)

	rt := NewCacheTransport(setBelow{name: "Authorization", value: "Bearer bob"}, shared,
		WithStaleWhileRevalidate(0)).(*cacheTransport)
	doGet(t, &http.Client{Transport: rt}, url)
	rt.wg.Wait()

	entry, ok := mustGet(t, shared, DefaultCacheKey(getReq(t, url)))
	require.True(t, ok, "the anonymous entry is missing")
	require.Equal(t, anonDoc.body, string(entry.Body), "the background refresh must not store bob's response")
	resp, body := doGet(t, &http.Client{Transport: rt}, url)
	require.Equal(t, bobDoc.body, body, "bob wants his own document from the network")
	require.False(t, FromCache(resp), "bob wants his own document from the network")
}

func TestCacheBypassIsPerTransport(t *testing.T) {
	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"": anonDoc, "Bearer alice": aliceDoc},
		header:   map[string]string{"Cache-Control": "max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/page"
	shared := NewMemoryCache(10)
	credentialed := &http.Client{
		Transport: NewCacheTransport(setBelow{name: "Authorization", value: "Bearer alice"}, shared, WithFreshness()),
	}
	plain := &http.Client{Transport: NewCacheTransport(nil, shared, WithFreshness())}

	doGet(t, credentialed, url)
	doGet(t, plain, url)
	resp, body := doGet(t, plain, url)
	require.Equal(t, anonDoc.body, body, "plain transport")
	require.True(t, FromCache(resp), "another transport's bypass must not affect the plain transport")
}

func TestCacheCredentialsBelowCacheCoalescing(t *testing.T) {
	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"Bearer alice": aliceDoc, "Bearer bob": bobDoc},
		header:   map[string]string{"Cache-Control": "private, max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/me"
	shared := NewMemoryCache(10)
	alice := clientBelow(setBelow{name: "Authorization", value: "Bearer alice"},
		WithETagCache(shared, WithFreshness(), WithCoalescing()))
	bob := clientBelow(setBelow{name: "Authorization", value: "Bearer bob"},
		WithETagCache(shared, WithFreshness(), WithCoalescing()))

	getAs(t, alice, url)
	body, xc := getAs(t, bob, url)
	require.Equal(t, bobDoc.body, body, "bob wants his own document")
	require.Empty(t, xc, "bob's X-Cache")
}

func TestCoalescerResultShowsSentRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") }))
	t.Cleanup(srv.Close)

	type ctxKey struct{}

	ctx := context.WithValue(context.Background(), ctxKey{}, "waiter")

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := newCoalescer(setBelow{name: "Authorization", value: "Bearer alice"}, 1<<20).RoundTrip(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.NotSame(t, req, resp.Request, "resp.Request should show the headers sent")
	require.Equal(t, "Bearer alice", resp.Request.Header.Get("Authorization"), "resp.Request should show the headers sent")
	require.Equal(t, "waiter", resp.Request.Context().Value(ctxKey{}), "resp.Request should carry the waiter's context")
	require.Empty(t, req.Header.Get("Authorization"), "the waiter's request was modified")

	plain, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err = newCoalescer(http.DefaultTransport, 1<<20).RoundTrip(plain)
	require.NoError(t, err)
	resp.Body.Close()
	require.Same(t, plain, resp.Request,
		"resp.Request should be the waiter's own request when nothing beneath changed it")
}

func TestCacheCredentialsBelowCacheConcurrentCoalescing(t *testing.T) {
	credentialsBelowConcurrently(t, WithCoalescing())
}

func TestDefaultCacheKeyIgnoresAPMHeaders(t *testing.T) {
	base := DefaultCacheKey(getReq(t, "http://example.com/me"))
	for _, name := range apmHeaders {
		t.Run(name, func(t *testing.T) {
			req := getReq(t, "http://example.com/me")
			req.Header.Set(name, "v")
			assert.Equal(t, base, DefaultCacheKey(req), "%s changed the key", name)
		})
	}
}

func TestCacheAPMHeaderBelowCacheStillCached(t *testing.T) {
	for _, name := range apmHeaders {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Cache-Control", "max-age=60")
				fmt.Fprint(w, "hello")
			}))
			t.Cleanup(srv.Close)

			var logs lockedBuffer

			c := clientBelow(setBelow{name: name, value: "per-request"},
				WithLogger(slog.New(slog.NewTextHandler(&logs, nil))), WithETagCache(NewMemoryCache(10), WithFreshness()))
			for range 3 {
				body, _ := getAs(t, c, srv.URL)
				require.Equal(t, "hello", body)
			}

			require.Equal(t, int32(1), hits.Load(), "a transport adding %s must not disable the cache", name)
			require.NotContains(t, logs.String(), "cache disabled", "a transport adding %s must not disable the cache", name)
		})
	}
}

type identityDoc struct {
	body string
	mod  time.Time
}

type identityOrigin struct {
	idHeader string
	docs     map[string]identityDoc
	header   map[string]string

	mu   sync.Mutex
	seen []identitySeen
}

func (o *identityOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	who := r.Header.Get(o.idHeader)
	o.mu.Lock()
	o.seen = append(o.seen, identitySeen{who, r.Header.Get("If-Modified-Since")})
	o.mu.Unlock()

	d, ok := o.docs[who]
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	for k, v := range o.header {
		w.Header().Set(k, v)
	}

	http.ServeContent(w, r, "", d.mod, strings.NewReader(d.body))
}

func (o *identityOrigin) requests() []identitySeen {
	o.mu.Lock()
	defer o.mu.Unlock()

	return append([]identitySeen(nil), o.seen...)
}

type identitySeen struct{ who, ims string }

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.String()
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.Write(p)
}

type setBelow struct {
	name, value string
	next        http.RoundTripper
}

func (s setBelow) RoundTrip(req *http.Request) (*http.Response, error) {
	next := s.next
	if next == nil {
		next = http.DefaultTransport
	}

	r := req.Clone(req.Context())
	r.Header.Set(s.name, s.value)

	return next.RoundTrip(r)
}

type staticToken string

func (s staticToken) Token(context.Context, string) (string, error) { return string(s), nil }

func clientBelow(rt http.RoundTripper, opts ...Option) *Client {
	return fastClient(append([]Option{WithHTTPClient(&http.Client{Transport: rt})}, opts...)...)
}

func credentialsBelowConcurrently(t *testing.T, opts ...CacheOption) {
	t.Helper()

	o := &identityOrigin{
		idHeader: "Authorization",
		docs:     map[string]identityDoc{"Bearer alice": aliceDoc, "Bearer bob": bobDoc},
		header:   map[string]string{"Cache-Control": "private, max-age=60"},
	}
	url := newIdentityOrigin(t, o) + "/me"
	shared := NewMemoryCache(10)

	cacheOpts := append([]CacheOption{WithFreshness()}, opts...)
	users := map[string]*Client{
		aliceDoc.body: clientBelow(setBelow{name: "Authorization", value: "Bearer alice"}, WithETagCache(shared, cacheOpts...)),
		bobDoc.body:   clientBelow(setBelow{name: "Authorization", value: "Bearer bob"}, WithETagCache(shared, cacheOpts...)),
	}

	for round := range 3 {
		var wg sync.WaitGroup

		for range 10 {
			for want, c := range users {
				wg.Add(1)
				go func() {
					defer wg.Done()

					body, _ := getAsErr(c, url)
					assert.Equal(t, want, body, "round %d", round)
				}()
			}
		}

		wg.Wait()
	}
}

func getAs(t *testing.T, c *Client, url string, header ...string) (body, xcache string) {
	t.Helper()

	req, err := NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)

	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}

	resp, err := c.DoRequest(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(b), resp.Header.Get(HeaderXCache)
}

func getAsErr(c *Client, url string) (body, xcache string) {
	req, err := NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return "error: " + err.Error(), ""
	}

	resp, err := c.DoRequest(req)
	if err != nil {
		return "error: " + err.Error(), ""
	}
	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "error: " + err.Error(), ""
	}

	return string(b), resp.Header.Get(HeaderXCache)
}

func newIdentityOrigin(t *testing.T, o *identityOrigin) string {
	t.Helper()

	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)

	return srv.URL
}
