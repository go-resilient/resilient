package resilient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLastModifiedValidation(t *testing.T) {
	o := &semOrigin{lastModified: lastMod, body: "hello"}
	url := newSemOrigin(t, o)
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	doGet(t, hc, url)
	require.Equal(t, 1, entryCount(cache), "a response with only Last-Modified was not stored")
	resp, body := doGet(t, hc, url)
	_, cond := o.stats()

	require.True(t, FromCache(resp), "want a cached 200")
	require.Equal(t, "hello", body)
	require.Equal(t, "|"+lastMod, cond[1], "want If-Modified-Since")
	stored, _ := mustGet(t, cache, DefaultCacheKey(getReq(t, url)))
	assert.Equal(t, lastMod, stored.LastModified)
}

func TestBothValidatorsSent(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, lastModified: lastMod, body: "hello"}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10))
	doGet(t, hc, url)
	doGet(t, hc, url)

	_, cond := o.stats()
	require.Equal(t, `"v1"|`+lastMod, cond[1], "want both validators")
}

func TestFreshHitSkipsNetwork(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)
	clk.advance(10 * time.Second)

	resp, body := doGet(t, hc, url)
	hits, _ := o.stats()
	require.Equal(t, 1, hits, "want a fresh hit")
	require.True(t, FromCache(resp), "want a fresh hit")
	require.False(t, IsStale(resp), "want a fresh hit")
	require.Equal(t, "hello", body)
	require.Equal(t, "10", resp.Header.Get("Age"))
	clk.advance(51 * time.Second)
	doGet(t, hc, url)

	hits, _ = o.stats()
	require.Equal(t, 2, hits, "a stale entry must be revalidated")
}

func TestFreshnessDisabledByDefault(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10))
	doGet(t, hc, url)
	doGet(t, hc, url)

	hits, _ := o.stats()
	require.Equal(t, 2, hits, "without WithFreshness every request revalidates")
}

func TestFreshnessExpires(t *testing.T) {
	date := time.Unix(1_700_000_000, 0).UTC()
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{
		"Date":    date.Format(http.TimeFormat),
		"Expires": date.Add(60 * time.Second).Format(http.TimeFormat),
	}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)
	clk.advance(59 * time.Second)
	doGet(t, hc, url)

	hits, _ := o.stats()
	require.Equal(t, 1, hits, "within Expires")
	clk.advance(2 * time.Second)
	doGet(t, hc, url)

	hits, _ = o.stats()
	require.Equal(t, 2, hits, "after Expires")
}

func TestFreshnessRequestDirectives(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)

	steps := []struct {
		header       []string
		expectedHits int
	}{
		{header: []string{"Cache-Control", "no-cache"}, expectedHits: 2},
		{header: []string{"Cache-Control", "max-age=5"}, expectedHits: 3},
		{header: []string{"Pragma", "no-cache"}, expectedHits: 4},
		{header: nil, expectedHits: 4},
	}
	for _, s := range steps {
		clk.advance(10 * time.Second)

		resp, body := doGet(t, hc, url, s.header...)
		hits, _ := o.stats()
		require.Equal(t, s.expectedHits, hits, "%v", s.header)
		require.Equal(t, "hello", body, "%v", s.header)
		require.True(t, FromCache(resp), "%v", s.header)
	}
}

func TestFreshnessResponseNoCache(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "no-cache, max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)
	doGet(t, hc, url)

	hits, _ := o.stats()
	require.Equal(t, 2, hits, "no-cache responses must always be revalidated")
}

func TestFreshResponseWithoutValidators(t *testing.T) {
	o := &semOrigin{body: "hello", header: map[string]string{"Cache-Control": "max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)
	_, body := doGet(t, hc, url)
	require.Equal(t, "hello", body)

	hits, _ := o.stats()
	require.Equal(t, 1, hits, "a fresh response without validators should be stored with freshness on")

	cache := NewMemoryCache(10)
	hc, _, _ = semClient(cache)
	doGet(t, hc, url)
	require.Equal(t, 0, entryCount(cache), "stored a response without validators with freshness off")
}

func TestRequestNoStoreBypasses(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello"}
	url := newSemOrigin(t, o)
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	doGet(t, hc, url)
	resp, _ := doGet(t, hc, url, "Cache-Control", "no-store")
	hits, cond := o.stats()
	require.Equal(t, 2, hits, "no-store must bypass the cache")
	require.Equal(t, "|", cond[1], "no-store must bypass the cache")
	require.False(t, FromCache(resp), "no-store must bypass the cache")
}

func TestFreshRangeServedFromCache(t *testing.T) {
	o := &semOrigin{etag: `W/"v1"`, body: "hello world", header: map[string]string{"Cache-Control": "max-age=60"}}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)
	resp, body := doGet(t, hc, url, "Range", "bytes=0-4")
	hits, _ := o.stats()
	require.Equal(t, 1, hits, "want a 206 from the fresh entry")
	require.Equal(t, http.StatusPartialContent, resp.StatusCode)
	require.Equal(t, "hello", body)
	require.True(t, FromCache(resp), "want a 206 from the fresh entry")
}

func TestStaleIfError(t *testing.T) {
	testCases := []struct {
		name          string
		cacheControl  string
		cacheOptions  []CacheOption
		advance       time.Duration
		breakOrigin   func(o *semOrigin)
		expectedStale bool
	}{
		{
			name: "503 within window", cacheControl: "max-age=10", cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance: 20 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 503 }, expectedStale: true,
		},
		{
			name: "transport error", cacheControl: "max-age=10", cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance: 20 * time.Second, breakOrigin: func(o *semOrigin) { o.down = true }, expectedStale: true,
		},
		{
			name: "404 is not an error", cacheControl: "max-age=10", cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance: 20 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 404 }, expectedStale: false,
		},
		{
			name: "beyond window", cacheControl: "max-age=10", cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance: 100 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 503 }, expectedStale: false,
		},
		{
			name: "response directive wins", cacheControl: "max-age=10, stale-if-error=5",
			cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance:      20 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 503 }, expectedStale: false,
		},
		{
			name: "must-revalidate", cacheControl: "max-age=10, must-revalidate",
			cacheOptions: []CacheOption{WithStaleIfError(time.Minute)},
			advance:      20 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 503 }, expectedStale: false,
		},
		{
			name: "disabled by default", cacheControl: "max-age=10", cacheOptions: nil,
			advance: 20 * time.Second, breakOrigin: func(o *semOrigin) { o.fail = 503 }, expectedStale: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": tc.cacheControl}}
			url := newSemOrigin(t, o)
			hc, _, clk := semClient(NewMemoryCache(10), tc.cacheOptions...)
			doGet(t, hc, url)
			clk.advance(tc.advance)
			o.set(tc.breakOrigin)

			req, _ := http.NewRequest(http.MethodGet, url, nil)

			resp, err := hc.Do(req)
			if tc.expectedStale {
				require.NoError(t, err, "want the stale entry")

				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				require.True(t, IsStale(resp))
				require.True(t, FromCache(resp))
				require.Equal(t, "hello", string(body))
				require.Equal(t, 200, resp.StatusCode)

				return
			}

			if err == nil {
				defer resp.Body.Close()

				require.False(t, IsStale(resp), "served stale; want the failure (status %d)", resp.StatusCode)
			}
		})
	}

	t.Run("caller cancellation", func(t *testing.T) {
		o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=10"}}
		url := newSemOrigin(t, o)
		hc, _, clk := semClient(NewMemoryCache(10), WithStaleIfError(time.Hour))
		doGet(t, hc, url)
		clk.advance(20 * time.Second)

		gate := make(chan struct{})

		t.Cleanup(func() { close(gate) })
		o.set(func(o *semOrigin) { o.gate = gate })

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)

		resp, err := hc.Do(req)
		if err == nil {
			resp.Body.Close()
		}

		require.ErrorIs(t, err, context.DeadlineExceeded, "the caller's cancellation must be returned")
	})
}

func TestStaleWhileRevalidate(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "v1", header: map[string]string{"Cache-Control": "max-age=10"}}
	url := newSemOrigin(t, o)
	hc, rt, clk := semClient(NewMemoryCache(10), WithStaleWhileRevalidate(30*time.Second))
	doGet(t, hc, url)
	clk.advance(15 * time.Second)
	o.set(func(o *semOrigin) { o.etag, o.body = `"v2"`, "v2" })

	resp, body := doGet(t, hc, url)
	require.True(t, IsStale(resp), "want the stale entry at once")
	require.Equal(t, "v1", body, "want the stale entry at once")
	rt.wg.Wait()

	hits, cond := o.stats()
	require.Equal(t, 2, hits, "want one background revalidation")
	require.Equal(t, `"v1"|`, cond[1], "want one background revalidation")
	resp, body = doGet(t, hc, url)
	hits, _ = o.stats()
	require.Equal(t, 2, hits, "the refreshed entry should be fresh")
	require.Equal(t, "v2", body, "the refreshed entry should be fresh")
	require.False(t, IsStale(resp), "the refreshed entry should be fresh")

	clk.advance(50 * time.Second)

	resp, _ = doGet(t, hc, url)
	hits, _ = o.stats()
	require.Equal(t, 3, hits, "beyond the window it must revalidate synchronously")
	require.False(t, IsStale(resp), "beyond the window it must revalidate synchronously")
}

func TestStaleWhileRevalidateSingleBackgroundRequest(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "v1", header: map[string]string{"Cache-Control": "max-age=10"}}
	url := newSemOrigin(t, o)
	hc, rt, clk := semClient(NewMemoryCache(10), WithStaleWhileRevalidate(30*time.Second))
	doGet(t, hc, url)
	clk.advance(15 * time.Second)

	gate := make(chan struct{})

	o.set(func(o *semOrigin) { o.gate = gate })

	for range 5 {
		resp, _ := doGet(t, hc, url)
		require.True(t, IsStale(resp), "want stale responses while the refresh is in flight")
	}

	close(gate)
	rt.wg.Wait()

	hits, _ := o.stats()
	require.Equal(t, 2, hits, "5 stale hits must start 1 background request")
}

func TestStaleWhileRevalidateHonoursMustRevalidate(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "v1", header: map[string]string{"Cache-Control": "max-age=10, must-revalidate"}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(NewMemoryCache(10), WithStaleWhileRevalidate(30*time.Second))
	doGet(t, hc, url)
	clk.advance(15 * time.Second)

	resp, _ := doGet(t, hc, url)
	require.False(t, IsStale(resp), "served stale despite must-revalidate")
}

func TestIsStaleAndFromCache(t *testing.T) {
	testCases := []struct {
		name              string
		marked            string
		xCache            string
		expectedFromCache bool
		expectedStale     bool
	}{
		{name: "HIT", marked: CacheStatusHit, xCache: "HIT", expectedFromCache: true, expectedStale: false},
		{name: "STALE", marked: CacheStatusStale, xCache: "STALE", expectedFromCache: true, expectedStale: true},
		{name: "HIT, header removed", marked: CacheStatusHit, xCache: "", expectedFromCache: true, expectedStale: false},
		{name: "network HIT", xCache: "HIT", expectedFromCache: false, expectedStale: false},
		{name: "network STALE", xCache: "STALE", expectedFromCache: false, expectedStale: false},
		{name: "MISS", xCache: "MISS", expectedFromCache: false, expectedStale: false},
		{name: "empty", xCache: "", expectedFromCache: false, expectedStale: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Header: http.Header{"X-Cache": {tc.xCache}}}
			if tc.marked != "" {
				markCacheServed(resp, tc.marked)
			}

			assert.Equal(t, tc.expectedFromCache, FromCache(resp), "FromCache")
			assert.Equal(t, tc.expectedStale, IsStale(resp), "IsStale")
		})
	}

	assert.False(t, FromCache(nil), "nil response")
	assert.False(t, IsStale(nil), "nil response")
}

func TestStaleEntryFromCustomBackendHasNoSetCookie(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello"}
	url := newSemOrigin(t, o)
	cache := NewMemoryCache(10)
	seedEntry(t, cache, url, DefaultCacheKey(getReq(t, url)), &CachedResponse{
		ETag: `"v1"`, StatusCode: 200, Body: []byte("hello"), StoredAt: newFakeClock().now(),
		Header: http.Header{"Set-Cookie": {"a=b"}, "Cache-Control": {"max-age=60"}},
	})
	hc, _, _ := semClient(cache, WithFreshness())
	resp, _ := doGet(t, hc, url)
	hits, _ := o.stats()
	require.Equal(t, 0, hits)
	require.Empty(t, resp.Header.Get("Set-Cookie"))
	require.True(t, strings.EqualFold(resp.Header.Get("X-Cache"), "HIT"), "X-Cache = %q", resp.Header.Get("X-Cache"))
}

func TestFreshHitAfter304ServesNoSetCookie(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "no-cache"}}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	doGet(t, hc, url)

	o.set(func(o *semOrigin) { o.header = map[string]string{"Cache-Control": "max-age=60", "Set-Cookie": "a=2"} })

	resp, _ := doGet(t, hc, url)
	require.True(t, FromCache(resp), "want the validating 304")
	require.Equal(t, "a=2", resp.Header.Get("Set-Cookie"), "want the validating 304's a=2")
	resp, _ = doGet(t, hc, url)
	hits, _ := o.stats()
	require.Equal(t, 2, hits, "want a fresh HIT without the network")
	require.True(t, FromCache(resp), "want a fresh HIT")
	require.Empty(t, resp.Header.Get("Set-Cookie"), "want a fresh HIT without Set-Cookie")
}

func TestLastModified304ForwardsSetCookie(t *testing.T) {
	o := &semOrigin{lastModified: lastMod, body: "hello"}
	url := newSemOrigin(t, o)
	hc, _, _ := semClient(NewMemoryCache(10))
	doGet(t, hc, url)

	o.set(func(o *semOrigin) { o.header = map[string]string{"Set-Cookie": "a=2"} })

	resp, _ := doGet(t, hc, url)
	_, cond := o.stats()
	require.Equal(t, "|"+lastMod, cond[1], "want If-Modified-Since only")
	require.True(t, FromCache(resp), "want the If-Modified-Since 304")
	require.Equal(t, "a=2", resp.Header.Get("Set-Cookie"), "want the If-Modified-Since 304's a=2")
}

func TestBackgroundRevalidationDropsSetCookie(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "v1", header: map[string]string{"Cache-Control": "max-age=10"}}
	url := newSemOrigin(t, o)
	cache := NewMemoryCache(10)
	hc, rt, clk := semClient(cache, WithStaleWhileRevalidate(30*time.Second))
	doGet(t, hc, url)
	clk.advance(15 * time.Second)
	o.set(func(o *semOrigin) { o.header = map[string]string{"Cache-Control": "max-age=10", "Set-Cookie": "a=2"} })

	resp, _ := doGet(t, hc, url)
	require.True(t, IsStale(resp), "want the stale entry")
	require.Empty(t, resp.Header.Get("Set-Cookie"), "want the stale entry without Set-Cookie")
	rt.wg.Wait()

	hits, _ := o.stats()
	require.Equal(t, 2, hits, "want one background revalidation")
	stored, _ := mustGet(t, cache, DefaultCacheKey(getReq(t, url)))
	assert.Empty(t, stored.Header.Values("Set-Cookie"), "the background 304's cookie must not be stored")
	resp, _ = doGet(t, hc, url)
	assert.True(t, FromCache(resp), "want a fresh HIT")
	assert.False(t, IsStale(resp), "want a fresh HIT")
	assert.Empty(t, resp.Header.Get("Set-Cookie"), "want a fresh HIT without Set-Cookie")
}

func TestStaleIfErrorRespectsRequestNoCache(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=10"}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(NewMemoryCache(10), WithStaleIfError(time.Hour))
	doGet(t, hc, url)
	clk.advance(20 * time.Second)
	o.set(func(o *semOrigin) { o.fail = 503 })

	resp, _ := doGet(t, hc, url, "Cache-Control", "no-cache")
	require.False(t, IsStale(resp), "a no-cache request must not get an unvalidated stored response")
	require.Equal(t, 503, resp.StatusCode, "a no-cache request must not get an unvalidated stored response")
}

func TestStaleIfErrorOnAttemptTimeout(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=10"}}
	url := newSemOrigin(t, o)
	clk := newFakeClock()
	c := fastClient(WithAttemptTimeout(100*time.Millisecond), WithRetryMax(0),
		WithETagCache(NewMemoryCache(10), WithStaleIfError(time.Hour)))
	c.HTTPClient.Transport.(*cacheTransport).now = clk.now
	resp, err := c.Get(url)
	require.NoError(t, err)
	readAndClose(t, resp)
	clk.advance(20 * time.Second)

	gate := make(chan struct{})

	t.Cleanup(func() { close(gate) })
	o.set(func(o *semOrigin) { o.gate = gate })

	resp, err = c.Get(url)
	require.NoError(t, err, "a timed-out attempt is a server failure and should get the stale entry")
	body := readAndClose(t, resp)
	require.True(t, IsStale(resp))
	require.Equal(t, "hello", body)
}

func TestVaryMarkerFromLossyBackendIsNeverServed(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=10", "Vary": "Accept-Language"}}
	url := newSemOrigin(t, o)
	hc, _, clk := semClient(lossyCache{NewMemoryCache(10)}, WithStaleIfError(time.Hour))
	doGet(t, hc, url, "Accept-Language", "en")
	clk.advance(20 * time.Second)
	o.set(func(o *semOrigin) { o.fail = 503 })

	resp, body := doGet(t, hc, url, "Accept-Language", "en")
	if resp.StatusCode == 200 {
		require.NotEmpty(t, body, "served the Vary marker as an empty 200 (stale=%v)", IsStale(resp))
	}
}

type lossyCache struct{ *MemoryCache }

func (c lossyCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	e, ok, err := c.MemoryCache.Get(ctx, key)
	if ok {
		e = e.Clone()
		e.VaryFields = nil
	}

	return e, ok, err
}

type semOrigin struct {
	mu           sync.Mutex
	etag         string
	lastModified string
	body         string
	header       map[string]string
	fail         int
	down         bool
	gate         chan struct{}
	hits         int
	cond         []string
}

func (o *semOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	o.hits++
	inm, ims := r.Header.Get("If-None-Match"), r.Header.Get("If-Modified-Since")
	o.cond = append(o.cond, inm+"|"+ims)
	etag, lm, body, fail, down, gate := o.etag, o.lastModified, o.body, o.fail, o.down, o.gate

	header := map[string]string{}
	for k, v := range o.header {
		header[k] = v
	}
	o.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}

	if down {
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()

		return
	}

	for k, v := range header {
		w.Header().Set(k, v)
	}

	if fail != 0 {
		w.WriteHeader(fail)
		return
	}

	if etag != "" {
		w.Header().Set("ETag", etag)
	}

	if lm != "" {
		w.Header().Set("Last-Modified", lm)
	}

	if (inm != "" && inm == etag) || (inm == "" && ims != "" && ims == lm) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	_, _ = io.WriteString(w, body)
}

func (o *semOrigin) set(f func(o *semOrigin)) {
	o.mu.Lock()
	defer o.mu.Unlock()

	f(o)
}

func (o *semOrigin) stats() (int, []string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.hits, append([]string(nil), o.cond...)
}

func newSemOrigin(t *testing.T, o *semOrigin) string {
	t.Helper()

	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)

	return srv.URL
}

func semClient(cache Cache, opts ...CacheOption) (*http.Client, *cacheTransport, *fakeClock) {
	clk := newFakeClock()
	rt := NewCacheTransport(nil, cache, opts...).(*cacheTransport)
	rt.now = clk.now

	return &http.Client{Transport: rt}, rt, clk
}
