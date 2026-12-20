package resilient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoalescingDoesNotShareSetCookie(t *testing.T) {
	h, hits, arrived, release := gatedHandler(func(w http.ResponseWriter, _ *http.Request, n int32) {
		w.Header().Set("Set-Cookie", fmt.Sprintf("sid=%d", n))
		_, _ = io.WriteString(w, "hello")
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}
	bg := context.Background()

	results := getConcurrently(t, hc, srv.URL, arrived, release, bg, bg, bg)

	seen := map[string]bool{}

	for i, r := range results {
		assert.Equalf(t, "hello", r.body, "caller %d body", i)
		assert.NotEmptyf(t, r.cookie, "caller %d cookie", i)
		assert.Falsef(t, seen[r.cookie], "caller %d got another caller's cookie %q", i, r.cookie)
		seen[r.cookie] = true
	}

	assert.Equal(t, int32(3), hits.Load(), "each caller needs its own request, so its own cookie")
}

func TestCoalescingStopsOnceCacheIsBypassed(t *testing.T) {
	gated, _, arrived, release := gatedHandler(echoAuthorization)

	var warm atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !warm.Load() {
			echoAuthorization(w, r, 0)
			return
		}

		gated.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	rt := NewCacheTransport(tenantBelow{http.DefaultTransport}, NewMemoryCache(10), WithCoalescing())
	hc := &http.Client{Transport: rt}

	req, err := http.NewRequestWithContext(tenantCtx("warmup"), http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.True(t, rt.(*cacheTransport).bypass.Load(), "test setup: the cache should have turned itself off")
	warm.Store(true)

	results := getConcurrently(t, hc, srv.URL, arrived, release, context.Background(), tenantCtx("bob"))
	assert.Equal(t, "private data for ", results[0].body)
	assert.Equal(t, "private data for Bearer bob", results[1].body)
}

func TestCoalescingDoesNotShareBeforeBypassIsDetected(t *testing.T) {
	h, _, arrived, release := gatedHandler(echoAuthorization)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	hc := &http.Client{Transport: NewCacheTransport(tenantBelow{http.DefaultTransport}, NewMemoryCache(10), WithCoalescing())}

	results := getConcurrently(t, hc, srv.URL, arrived, release, tenantCtx("alice"), tenantCtx("bob"))
	assert.Equal(t, "private data for Bearer alice", results[0].body)
	assert.Equal(t, "private data for Bearer bob", results[1].body)
}

func TestCoalescingSurvivesTracingHeaderBelow(t *testing.T) {
	h, hits, arrived, release := gatedHandler(func(w http.ResponseWriter, _ *http.Request, _ int32) { _, _ = io.WriteString(w, "hello") })
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	hc := &http.Client{Transport: NewCacheTransport(&traceBelow{next: http.DefaultTransport}, NewMemoryCache(10), WithCoalescing())}
	bg := context.Background()

	results := getConcurrently(t, hc, srv.URL, arrived, release, bg, bg, bg)
	for i, r := range results {
		assert.Equalf(t, "hello", r.body, "caller %d", i)
	}

	assert.Equal(t, int32(1), hits.Load(), "a tracing header must not stop callers merging")
}

func TestCacheDoesNotReuseResponseThatSetsCookie(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := hits.Add(1)

		w.Header().Set("Cache-Control", "max-age=600")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Set-Cookie", fmt.Sprintf("sid=%d", n))
		fmt.Fprintf(w, "csrf-token-for-session-%d", n)
	}))
	t.Cleanup(srv.Close)

	cache := NewMemoryCache(10)
	hc := &http.Client{Transport: NewCacheTransport(nil, cache, WithFreshness())}

	for _, want := range []string{"csrf-token-for-session-1", "csrf-token-for-session-2"} {
		resp, body := doGet(t, hc, srv.URL)
		assert.Equal(t, want, body)
		assert.False(t, FromCache(resp), "a response that set a cookie must not be served from the cache")
	}

	assert.Zero(t, entryCount(cache), "nothing should be stored")
}

func TestCacheDropsEntryWhenResponseStartsSettingCookie(t *testing.T) {
	var setCookie atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")

		if setCookie.Load() {
			w.Header().Set("Set-Cookie", "sid=1")
		}

		_, _ = io.WriteString(w, "hello")
	}))
	t.Cleanup(srv.Close)

	cache := NewMemoryCache(10)
	hc := &http.Client{Transport: NewCacheTransport(nil, cache)}

	doGet(t, hc, srv.URL)
	require.Equal(t, 1, entryCount(cache), "test setup: the plain response should be stored")
	setCookie.Store(true)
	doGet(t, hc, srv.URL)
	assert.Zero(t, entryCount(cache), "the entry the new response replaced should be gone")
}

type tenantBelow struct{ next http.RoundTripper }

func (b tenantBelow) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	if tenant, ok := req.Context().Value(tenantKey{}).(string); ok {
		r.Header.Set("Authorization", "Bearer "+tenant)
	}

	return b.next.RoundTrip(r)
}

type tenantKey struct{}

type tenantResult struct{ body, cookie string }

type traceBelow struct {
	next http.RoundTripper
	n    atomic.Int64
}

func (b *traceBelow) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Traceparent", fmt.Sprintf("trace-%d", b.n.Add(1)))

	return b.next.RoundTrip(r)
}

func echoAuthorization(w http.ResponseWriter, r *http.Request, _ int32) {
	_, _ = io.WriteString(w, "private data for "+r.Header.Get("Authorization"))
}

func gatedHandler(respond func(w http.ResponseWriter, r *http.Request, n int32)) (http.Handler, *atomic.Int32, <-chan struct{}, func()) {
	var hits atomic.Int32

	arrived, gate := make(chan struct{}), make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			close(arrived)
			<-gate
		}

		respond(w, r, n)
	})

	return h, &hits, arrived, sync.OnceFunc(func() { close(gate) })
}

func getConcurrently(t *testing.T, hc *http.Client, url string, arrived <-chan struct{}, release func(), ctxs ...context.Context) []tenantResult {
	t.Helper()

	results := make([]tenantResult, len(ctxs))

	var wg sync.WaitGroup

	get := func(i int) {
		defer wg.Done()

		req, err := http.NewRequestWithContext(ctxs[i], http.MethodGet, url, nil)
		if !assert.NoError(t, err) {
			return
		}

		resp, err := hc.Do(req)
		if !assert.NoError(t, err) {
			return
		}
		defer resp.Body.Close()

		b, err := io.ReadAll(resp.Body)
		assert.NoError(t, err)

		results[i] = tenantResult{string(b), resp.Header.Get("Set-Cookie")}
	}

	wg.Add(len(ctxs))

	go get(0)

	<-arrived

	for i := 1; i < len(ctxs); i++ {
		go get(i)
	}

	time.Sleep(100 * time.Millisecond)
	release()
	wg.Wait()

	return results
}

func tenantCtx(tenant string) context.Context {
	return context.WithValue(context.Background(), tenantKey{}, tenant)
}
