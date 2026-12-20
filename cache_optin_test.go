package resilient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheSignalsIgnoreServerXCacheWithoutCache(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderXCache, strings.TrimPrefix(r.URL.Path, "/"))
		w.Header().Set(HeaderCacheControl, "max-age=3600")
		w.Header().Set(HeaderETag, `"e"`)
		_, _ = io.WriteString(w, "origin")
	}))
	t.Cleanup(srv.Close)

	c := New(WithRetryMax(0))

	senders := map[string]sender{
		"Client.Do":      c.Do,
		"StandardClient": c.StandardClient().Do,
		"http.Client":    (&http.Client{}).Do,
	}
	for name, send := range senders {
		for _, status := range []string{"HIT", "STALE", "HIT from upstream"} {
			t.Run(name+"/"+status, func(t *testing.T) {
				resp := fetchRead(t, send, srv.URL+"/"+status)
				assert.False(t, FromCache(resp), "FromCache trusted the server's X-Cache: %s", status)
				assert.False(t, IsStale(resp), "IsStale trusted the server's X-Cache: %s", status)
				assert.Equal(t, status, resp.Header.Get(HeaderXCache), "the server's X-Cache must reach the caller untouched")
			})
		}
	}
}

func TestHeaderRateLimiterOutsideDoIgnoresServerXCache(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))

	for range 3 {
		require.NoError(t, l.Wait(context.Background(), req))
		clk.advance(time.Second)
		l.Update(req, rateLimited(200, "RateLimit-Remaining", "50", "RateLimit-Reset", "60", HeaderXCache, "HIT"))
	}

	require.NoError(t, l.Wait(context.Background(), req),
		"a server's X-Cache: HIT kept a report from raising the window, though no cache of ours answered")
}

func TestCacheSignalsReportOwnAnswers(t *testing.T) {
	cacheOpts := func() []CacheOption {
		return []CacheOption{WithFreshness(), WithStaleIfError(time.Hour), WithStaleWhileRevalidate(time.Hour)}
	}

	senders := map[string]func() sender{
		"Client.Do": func() sender {
			return New(WithRetryMax(0), WithETagCache(NewMemoryCache(100), cacheOpts()...)).Do
		},
		"StandardClient": func() sender {
			return New(WithRetryMax(0), WithETagCache(NewMemoryCache(100), cacheOpts()...)).StandardClient().Do
		},
		"http.Client over NewCacheTransport": func() sender {
			return (&http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(100), cacheOpts()...)}).Do
		},
	}
	for name, newSender := range senders {
		t.Run(name, func(t *testing.T) {
			srv := cacheSignalOrigin(t)
			send := newSender()
			want := func(path string, fromCache, stale bool, header ...string) {
				t.Helper()
				resp := fetchRead(t, send, srv.URL+path, header...)
				assert.Equal(t, fromCache, FromCache(resp), "FromCache for %s", path)
				assert.Equal(t, stale, IsStale(resp), "IsStale for %s", path)
			}
			want("/fresh", false, false)
			want("/fresh", true, false)
			want("/etag", false, false)
			want("/etag", true, false)
			want("/sie", false, false)
			want("/sie", true, true)
			want("/swr", false, false)
			want("/swr", true, true)
			want("/redirect", false, false)
			want("/redirect", true, false)
			want("/proxyhit", false, false)
			want("/proxyhit", false, false)

			resp := fetchRead(t, send, srv.URL+"/absent", HeaderCacheControl, "only-if-cached")
			assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode, "only-if-cached with nothing stored")
			assert.False(t, FromCache(resp), "FromCache for the cache's 504")
		})
	}
}

func TestCacheSignalsSurviveCoalescing(t *testing.T) {
	var hits atomic.Int32

	arrived := make(chan struct{}, 10)
	release := make(chan struct{})
	gate := func() {
		arrived <- struct{}{}

		<-release
	}

	var gating atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		if gating.Load() {
			gate()
		}

		if r.URL.Path == "/proxyhit" {
			w.Header().Set(HeaderXCache, "HIT")
			_, _ = io.WriteString(w, "body")

			return
		}

		w.Header().Set(HeaderETag, `"e"`)

		if r.Header.Get(HeaderIfNoneMatch) == `"e"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "body")
	}))
	t.Cleanup(srv.Close)

	rt := NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())
	co := rt.(*cacheTransport).next.(*coalescer)
	hc := &http.Client{Transport: rt}
	fetchRead(t, hc.Do, srv.URL+"/etag")
	gating.Store(true)

	const callers = 3

	for _, tc := range []struct {
		path      string
		fromCache bool
	}{
		{path: "/etag", fromCache: true},
		{path: "/proxyhit", fromCache: false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			release = make(chan struct{})
			before := hits.Load()

			var wg sync.WaitGroup

			got := make([]*http.Response, callers)
			for i := range callers {
				wg.Go(func() { got[i] = fetchRead(t, hc.Do, srv.URL+tc.path) })
			}

			<-arrived
			waitParticipants(t, co, callers)
			close(release)
			wg.Wait()
			require.Equal(t, int32(1), hits.Load()-before, "network requests")

			for i, resp := range got {
				assert.Equalf(t, tc.fromCache, FromCache(resp), "caller %d", i)
				assert.Falsef(t, IsStale(resp), "caller %d", i)
			}
		})
	}
}

func TestHeaderRateLimiterOutsideDoKnowsCacheAnswers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderCacheControl, "max-age=3600")
		w.Header().Set("RateLimit-Remaining", "50")
		w.Header().Set("RateLimit-Reset", "60")
		_, _ = io.WriteString(w, "body")
	}))
	t.Cleanup(srv.Close)

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithFreshness())}
	fetchRead(t, hc.Do, srv.URL)
	cached := fetchRead(t, hc.Do, srv.URL)
	require.True(t, FromCache(cached), "second GET answered by the cache")

	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, srv.URL)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))

	for range 3 {
		require.NoError(t, l.Wait(context.Background(), req))
		clk.advance(time.Second)
		l.Update(req, cached)
	}

	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "a cached report handed back units")
}

func TestCacheSignalsSurviveRequestReplacement(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderCacheControl, "max-age=3600")
		_, _ = io.WriteString(w, "body")
	}))
	t.Cleanup(srv.Close)

	ct := NewCacheTransport(nil, NewMemoryCache(10), WithFreshness())
	replacing := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := ct.RoundTrip(req)
		if resp != nil {
			resp.Request = req.Clone(context.Background())
			resp.Header = resp.Header.Clone()
		}

		return resp, err
	})
	rebuilding := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := ct.RoundTrip(req)
		if resp == nil {
			return nil, err
		}

		return &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: resp.Body, Request: req}, err
	})

	fetchRead(t, (&http.Client{Transport: ct}).Do, srv.URL)
	assert.True(t, FromCache(fetchRead(t, (&http.Client{Transport: replacing}).Do, srv.URL)), "resp.Request replaced")
	rebuilt := fetchRead(t, (&http.Client{Transport: rebuilding}).Do, srv.URL)
	assert.Equal(t, "HIT", rebuilt.Header.Get(HeaderXCache), "the cache's own X-Cache is kept")
	assert.False(t, FromCache(rebuilt), "a rebuilt response is not the cache's")
}

func TestCacheServedRecordFreedWithResponse(t *testing.T) {
	var key weak.Pointer[http.Response]

	func() {
		resp := &http.Response{}
		markCacheServed(resp, CacheStatusHit)
		require.True(t, FromCache(resp))
		key = weak.Make(resp)
	}()

	deadline := time.Now().Add(5 * time.Second)

	for {
		runtime.GC()

		if _, ok := cacheServed.Load(key); !ok {
			return
		}

		if time.Now().After(deadline) {
			require.FailNow(t, "the record outlived its response")
		}

		time.Sleep(time.Millisecond)
	}
}

type sender func(*http.Request) (*http.Response, error)

func fetchRead(t *testing.T, send sender, url string, header ...string) *http.Response {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)

	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}

	resp, err := send(req)
	require.NoError(t, err, "GET %s", url)
	_, err = io.Copy(io.Discard, resp.Body)
	require.NoError(t, err, "reading %s", url)
	require.NoError(t, resp.Body.Close())

	return resp
}

func cacheSignalOrigin(t *testing.T) *httptest.Server {
	var failing atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fresh":
			w.Header().Set(HeaderCacheControl, "max-age=3600")
		case "/etag":
			w.Header().Set(HeaderCacheControl, "no-cache")
			w.Header().Set(HeaderETag, `"e"`)

			if r.Header.Get(HeaderIfNoneMatch) == `"e"` {
				w.Header().Set(HeaderXCache, "MISS from upstream")
				w.WriteHeader(http.StatusNotModified)

				return
			}
		case "/sie":
			if failing.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}

			failing.Store(true)
			w.Header().Set(HeaderCacheControl, "max-age=0, stale-if-error=3600")
			w.Header().Set(HeaderLastModified, lastMod)
		case "/swr":
			w.Header().Set(HeaderCacheControl, "max-age=0, stale-while-revalidate=3600")
			w.Header().Set(HeaderETag, `"s"`)

			if r.Header.Get(HeaderIfNoneMatch) == `"s"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}
		case "/redirect":
			http.Redirect(w, r, "/fresh", http.StatusFound)
			return
		case "/proxyhit":
			w.Header().Set(HeaderXCache, "HIT")
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}

		_, _ = io.WriteString(w, "body")
	}))
	t.Cleanup(srv.Close)

	return srv
}
