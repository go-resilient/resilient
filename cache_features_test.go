package resilient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheInvalidatesAfterUnsafeRequest(t *testing.T) {
	tests := []struct {
		method     string
		status     int
		invalidate bool
	}{
		{http.MethodPut, http.StatusOK, true},
		{http.MethodPut, http.StatusNoContent, true},
		{http.MethodPost, http.StatusCreated, true},
		{http.MethodPatch, http.StatusOK, true},
		{http.MethodDelete, http.StatusNoContent, true},
		{"PURGE", http.StatusOK, true},
		{http.MethodPost, http.StatusSeeOther, true},
		{http.MethodPut, http.StatusMovedPermanently, true},
		{http.MethodPut, http.StatusNotFound, false},
		{http.MethodPut, http.StatusConflict, false},
		{http.MethodPost, http.StatusInternalServerError, false},
		{http.MethodDelete, http.StatusServiceUnavailable, false},
		{http.MethodHead, http.StatusOK, false},
		{http.MethodOptions, http.StatusOK, false},
		{http.MethodTrace, http.StatusOK, false},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s %d", tt.method, tt.status), func(t *testing.T) {
			o := &featOrigin{status: tt.status}
			u := newFeatOrigin(t, o) + "/r"
			hc := featTransport(NewMemoryCache(10))
			featDo(t, hc, http.MethodGet, u)
			resp, _ := featDo(t, hc, http.MethodGet, u)
			require.True(t, FromCache(resp))

			resp, _ = featDo(t, hc, tt.method, u)
			require.Equal(t, tt.status, resp.StatusCode)

			resp, _ = featDo(t, hc, http.MethodGet, u)
			if tt.invalidate {
				assert.False(t, FromCache(resp), "GET after a successful %s must go to the origin", tt.method)
				assert.Equal(t, 2, o.getsFor("/r"))
			} else {
				assert.True(t, FromCache(resp), "GET after %s %d must still be served from the cache", tt.method, tt.status)
				assert.Equal(t, 1, o.getsFor("/r"))
			}
		})
	}
}

func TestCacheInvalidationTransportError(t *testing.T) {
	mem := NewMemoryCache(10)
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"

	var fail atomic.Bool

	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if fail.Load() {
			closeBody(req)
			return nil, errors.New("boom")
		}

		return http.DefaultTransport.RoundTrip(req)
	})
	hc := &http.Client{Transport: NewCacheTransport(next, mem, WithFreshness())}
	featDo(t, hc, http.MethodGet, u)
	fail.Store(true)

	req, err := http.NewRequest(http.MethodPut, u, strings.NewReader("x"))
	require.NoError(t, err)
	_, err = hc.Do(req)
	require.Error(t, err)
	fail.Store(false)

	resp, _ := featDo(t, hc, http.MethodGet, u)
	assert.True(t, FromCache(resp), "a transport error must invalidate nothing")
}

func TestCacheInvalidatesLocationAndContentLocation(t *testing.T) {
	other := &featOrigin{}
	otherURL := newFeatOrigin(t, other)

	tests := []struct {
		name            string
		location        func(base string) string
		contentLocation func(base string) string
		invalidated     []string
		kept            []string
	}{
		{
			name:            "relative",
			location:        func(string) string { return "/items/1" },
			contentLocation: func(string) string { return "items/2" },
			invalidated:     []string{"/items", "/items/1", "/items/2"},
			kept:            []string{"/items/3"},
		},
		{
			name:            "absolute same origin",
			location:        func(base string) string { return base + "/items/1" },
			contentLocation: func(base string) string { return base + "/items/2#frag" },
			invalidated:     []string{"/items", "/items/1", "/items/2"},
			kept:            []string{"/items/3"},
		},
		{
			name:        "other origin",
			location:    func(string) string { return otherURL + "/items/1" },
			invalidated: []string{"/items"},
			kept:        []string{"/items/1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{status: http.StatusCreated, header: http.Header{}}
			base := newFeatOrigin(t, o)
			o.mu.Lock()
			o.header.Set("Location", tt.location(base))

			if tt.contentLocation != nil {
				o.header.Set("Content-Location", tt.contentLocation(base))
			}
			o.mu.Unlock()

			hc := featTransport(NewMemoryCache(100))

			paths := append(append([]string{}, tt.invalidated...), tt.kept...)
			for _, p := range paths {
				featDo(t, hc, http.MethodGet, base+p)
				featDo(t, hc, http.MethodGet, otherURL+p)
			}

			featDo(t, hc, http.MethodPost, base+"/items")

			for _, p := range tt.invalidated {
				resp, _ := featDo(t, hc, http.MethodGet, base+p)
				assert.False(t, FromCache(resp), "%s must be invalidated", p)
			}

			for _, p := range tt.kept {
				resp, _ := featDo(t, hc, http.MethodGet, base+p)
				assert.True(t, FromCache(resp), "%s must be kept", p)
			}

			for _, p := range paths {
				resp, _ := featDo(t, hc, http.MethodGet, otherURL+p)
				assert.True(t, FromCache(resp), "another origin's %s must never be invalidated", p)
			}
		})
	}
}

func TestSameOrigin(t *testing.T) {
	tests := []struct {
		a, b string
		same bool
	}{
		{"http://a.test/x", "http://a.test/y", true},
		{"http://a.test/x", "http://a.test:80/y", true},
		{"https://a.test/x", "https://A.TEST:443/y", true},
		{"HTTP://a.test/x", "http://a.test/y", true},
		{"http://a.test/x", "https://a.test/x", false},
		{"http://a.test/x", "http://a.test:8080/x", false},
		{"http://a.test/x", "http://b.test/x", false},
		{"http://a.test/x", "http://sub.a.test/x", false},
	}
	for _, tt := range tests {
		t.Run(tt.a+" "+tt.b, func(t *testing.T) {
			a, err := url.Parse(tt.a)
			require.NoError(t, err)
			b, err := url.Parse(tt.b)
			require.NoError(t, err)
			assert.Equal(t, tt.same, sameOrigin(a, b))
		})
	}
}

// An unsafe request invalidates what is stored for its URL whatever the identity each entry was stored under (RFC 9111
// §4.4 invalidates by target URI): alice's PUT changed the resource bob reads too.
func TestCacheInvalidationReachesOtherIdentities(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	hc := featTransport(NewMemoryCache(10))
	featDo(t, hc, http.MethodGet, u, "Authorization", "alice")
	featDo(t, hc, http.MethodGet, u, "Authorization", "bob")
	featDo(t, hc, http.MethodPut, u, "Authorization", "alice", "Content-Type", "application/json")

	resp, _ := featDo(t, hc, http.MethodGet, u, "Authorization", "alice")
	assert.False(t, FromCache(resp), "alice's entry must be invalidated")
	resp, _ = featDo(t, hc, http.MethodGet, u, "Authorization", "bob")
	assert.False(t, FromCache(resp), "bob's entry, keyed apart, must be invalidated too")
}

func TestCacheInvalidationFailureDoesNotFailRequest(t *testing.T) {
	tests := []struct {
		name              string
		getErr, deleteErr error
		wantLog           string
	}{
		{name: "delete fails", deleteErr: errors.New("delete boom"), wantLog: "delete boom"},
		{name: "get fails", getErr: errors.New("get boom")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{}
			u := newFeatOrigin(t, o) + "/r"
			cache := &failingDeleteCache{MemoryCache: NewMemoryCache(10), deleteErr: tt.deleteErr}

			var logs safeBuffer

			c := fastClient(WithRetryMax(0), WithETagCache(cache, WithFreshness(),
				WithCacheLogger(slog.New(slog.NewTextHandler(&logs, nil)))))
			featDo(t, c, http.MethodGet, u)

			cache.getErr = tt.getErr

			resp, _ := featDo(t, c, http.MethodPut, u)
			assert.Equal(t, http.StatusNoContent, resp.StatusCode)
			assert.Positive(t, cache.deletes.Load(), "the entry must still be deleted, blind if need be")

			if tt.wantLog != "" {
				assert.Contains(t, logs.String(), tt.wantLog)
			}
		})
	}
}

func TestCacheInvalidatedVariantsAreNotResurrected(t *testing.T) {
	o := &featOrigin{vary: "Accept-Language"}
	u := newFeatOrigin(t, o) + "/r"

	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness(), WithCacheKeyFunc(urlKey)))
	for _, lang := range []string{"en", "fr", "en", "fr"} {
		featDo(t, c, http.MethodGet, u, "Accept-Language", lang)
	}

	require.Equal(t, 2, o.getsFor("/r"))

	featDo(t, c, http.MethodPut, u, "Accept-Language", "en")

	resp, body := featDo(t, c, http.MethodGet, u, "Accept-Language", "en")
	assert.False(t, FromCache(resp))
	assert.Equal(t, "/r v1 en", body)
	resp, body = featDo(t, c, http.MethodGet, u, "Accept-Language", "fr")
	assert.False(t, FromCache(resp), "the fr variant stored before the PUT must not be served again")
	assert.Equal(t, "/r v1 fr", body)
	resp, _ = featDo(t, c, http.MethodGet, u, "Accept-Language", "en")
	assert.True(t, FromCache(resp), "a variant stored after the marker is served")
}

func TestPurgeCache(t *testing.T) {
	t.Run("plain", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		mem := NewMemoryCache(10)
		c := fastClient(WithETagCache(mem, WithFreshness()))
		featDo(t, c, http.MethodGet, u)
		require.Equal(t, 1, entryCount(mem))

		req, err := http.NewRequest(http.MethodDelete, u, strings.NewReader("ignored"))
		require.NoError(t, err)
		require.NoError(t, c.PurgeCache(req))
		assert.Equal(t, 0, entryCount(mem), "only the URL's generation record is left")
		resp, _ := featDo(t, c, http.MethodGet, u)
		assert.False(t, FromCache(resp))
	})
	t.Run("vary", func(t *testing.T) {
		o := &featOrigin{vary: "Accept-Language"}
		u := newFeatOrigin(t, o) + "/r"
		mem := NewMemoryCache(10)
		c := fastClient(WithETagCache(mem, WithFreshness(), WithCacheKeyFunc(urlKey)))
		featDo(t, c, http.MethodGet, u, "Accept-Language", "en")
		featDo(t, c, http.MethodGet, u, "Accept-Language", "fr")
		require.Equal(t, 3, entryCount(mem), "marker and two variants")

		req, err := http.NewRequest(http.MethodGet, u, nil)
		require.NoError(t, err)
		req.Header.Set("Accept-Language", "en")
		require.NoError(t, c.PurgeCache(req))
		assert.Equal(t, 1, entryCount(mem), "the marker and the en variant are deleted, the fr one unreachable")
		resp, _ := featDo(t, c, http.MethodGet, u, "Accept-Language", "fr")
		assert.False(t, FromCache(resp))
	})
	t.Run("identity added by middleware", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		mem := NewMemoryCache(10)
		user := func(next http.RoundTripper) http.RoundTripper {
			return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				req = req.Clone(req.Context())
				req.Header.Set("X-User", "alice")

				return next.RoundTrip(req)
			})
		}
		c := fastClient(WithMiddleware(user), WithETagCache(mem, WithFreshness()))
		featDo(t, c, http.MethodGet, u)
		req, err := http.NewRequest(http.MethodGet, u, nil)
		require.NoError(t, err)
		require.NoError(t, c.PurgeCache(req))
		assert.Equal(t, 0, entryCount(mem))
	})
	t.Run("delete error", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		boom := errors.New("boom")
		cache := &failingDeleteCache{MemoryCache: NewMemoryCache(10), deleteErr: boom}
		c := fastClient(WithETagCache(cache, WithFreshness()))
		featDo(t, c, http.MethodGet, u)
		req, err := http.NewRequest(http.MethodGet, u, nil)
		require.NoError(t, err)
		assert.ErrorIs(t, c.PurgeCache(req), boom)
	})
}

func TestCacheMethodsWithoutCache(t *testing.T) {
	c := New()
	req, err := http.NewRequest(http.MethodGet, "http://a.test/", nil)
	require.NoError(t, err)
	assert.ErrorIs(t, c.PurgeCache(req), ErrNoCache)
	assert.ErrorIs(t, c.ClearCache(context.Background()), ErrNoCache)
}

func TestClearCache(t *testing.T) {
	tests := []struct {
		name        string
		cache       func(t *testing.T) Cache
		unsupported bool
	}{
		{name: "memory", cache: func(*testing.T) Cache { return NewMemoryCache(10) }},
		{name: "disk", cache: func(t *testing.T) Cache { return newDisk(t, t.TempDir(), 0) }},
		{name: "redis with scan", cache: func(*testing.T) Cache { return NewRedisCache(&scanRedis{fakeRedis: newFakeRedis()}) }},
		{name: "redis without scan", cache: func(*testing.T) Cache { return NewRedisCache(newFakeRedis()) }, unsupported: true},
		{name: "custom", cache: func(*testing.T) Cache { return struct{ Cache }{NewMemoryCache(10)} }, unsupported: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{}
			base := newFeatOrigin(t, o)
			c := fastClient(WithETagCache(tt.cache(t), WithFreshness()))
			featDo(t, c, http.MethodGet, base+"/a")
			featDo(t, c, http.MethodGet, base+"/b")

			err := c.ClearCache(context.Background())
			if tt.unsupported {
				assert.ErrorIs(t, err, errors.ErrUnsupported)
				return
			}

			require.NoError(t, err)

			for _, p := range []string{"/a", "/b"} {
				resp, _ := featDo(t, c, http.MethodGet, base+p)
				assert.False(t, FromCache(resp), "%s must be cleared", p)
			}

			assert.Equal(t, 4, o.totalGets())
		})
	}
}

func TestRedisCacheClearOnlyOwnPrefix(t *testing.T) {
	r := &scanRedis{fakeRedis: newFakeRedis()}
	prefix := "app[1]:"
	rc := NewRedisCache(r, WithRedisPrefix(prefix))
	ctx := context.Background()
	entry := &CachedResponse{StatusCode: http.StatusOK, Body: []byte("x"), Header: http.Header{}}
	require.NoError(t, rc.Set(ctx, "k1", entry))
	require.NoError(t, rc.Set(ctx, "k2", entry))

	hash := hashCacheKey("k3")

	foreign := []string{prefix + "notahash", "app1:" + hash, "other:" + hash, prefix + hash + "x"}
	for _, k := range foreign {
		r.data[k] = []byte("foreign")
	}

	require.NoError(t, rc.Clear(ctx))

	for _, k := range []string{"k1", "k2"} {
		_, ok, err := rc.Get(ctx, k)
		require.NoError(t, err)
		assert.False(t, ok, "%s must be cleared", k)
	}

	for _, k := range foreign {
		assert.Contains(t, r.data, k, "a key that isn't the cache's own must be kept")
	}

	require.Len(t, r.matches, 1)
	assert.Equal(t, `app\[1\]:*`, r.matches[0], "glob characters in the prefix must be escaped")
}

func TestMemoryCacheClear(t *testing.T) {
	m := NewMemoryCache(10)
	ctx := context.Background()
	require.NoError(t, m.Set(ctx, "a", &CachedResponse{Body: []byte("abc")}))
	require.NoError(t, m.Clear(ctx))
	assert.Equal(t, 0, m.Len())
	_, ok, _ := m.Get(ctx, "a")
	assert.False(t, ok)
	require.NoError(t, m.Set(ctx, "b", &CachedResponse{Body: []byte("abc")}))
	assert.Equal(t, 1, m.Len())

	var nilCache *MemoryCache
	assert.NoError(t, nilCache.Clear(ctx))
}

func TestDiskCacheClear(t *testing.T) {
	dir := t.TempDir()
	foreignTop := filepath.Join(dir, "notes.txt")
	foreignShard := filepath.Join(dir, "ab", "notes.txt")
	require.NoError(t, os.MkdirAll(filepath.Dir(foreignShard), 0o700))
	require.NoError(t, os.WriteFile(foreignTop, []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(foreignShard, []byte("x"), 0o600))
	d := newDisk(t, dir, 1<<20)
	ctx := context.Background()
	entry := &CachedResponse{StatusCode: http.StatusOK, Header: http.Header{}, Body: []byte(strings.Repeat("b", 100))}

	var wg sync.WaitGroup

	stop := make(chan struct{})

	for g := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				key := fmt.Sprintf("k%d-%d", g, i%20)
				assert.NoError(t, d.Set(ctx, key, entry))

				if got, ok, err := d.Get(ctx, key); assert.NoError(t, err) && ok {
					assert.Equal(t, entry.Body, got.Body)
				}
			}
		})
	}

	for range 20 {
		assert.NoError(t, d.Clear(ctx))
		time.Sleep(time.Millisecond)
	}

	close(stop)
	wg.Wait()

	require.NoError(t, d.Clear(ctx))
	assert.Equal(t, 0, d.Len())

	err := filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() && isEntryName(e.Name()) {
			t.Errorf("entry file %s left after Clear", p)
		}

		return err
	})
	require.NoError(t, err)
	assert.FileExists(t, foreignTop)
	assert.FileExists(t, foreignShard)

	require.NoError(t, d.Set(ctx, "after", entry))
	_, ok, err := d.Get(ctx, "after")
	require.NoError(t, err)
	assert.True(t, ok, "the cache must work after Clear")
	assert.Equal(t, 1, d.Len())
}

func TestContextWithoutCache(t *testing.T) {
	type sendFunc func(c *Client, ctx context.Context, u string) (*http.Response, error)

	tests := []struct {
		name string
		send sendFunc
	}{
		{"Do", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				return nil, err
			}

			return c.Do(req)
		}},
		{"DoRequest", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
			req, err := NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				return nil, err
			}

			return c.DoRequest(req)
		}},
		{"GetWithContext", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
			return c.GetWithContext(ctx, u)
		}},
		{"StandardClient", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
			if err != nil {
				return nil, err
			}

			return c.StandardClient().Do(req)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{}
			u := newFeatOrigin(t, o) + "/r"
			mem := NewMemoryCache(10)
			c := fastClient(WithETagCache(mem, WithFreshness()))
			bypass := ContextWithoutCache(context.Background())
			get := func(ctx context.Context) (fromCache bool, body string) {
				t.Helper()

				resp, err := tt.send(c, ctx, u)
				require.NoError(t, err)

				defer resp.Body.Close()

				b, err := io.ReadAll(resp.Body)
				require.NoError(t, err)

				return FromCache(resp), string(b)
			}

			cached, _ := get(bypass)
			assert.False(t, cached)
			assert.Equal(t, 0, entryCount(mem), "a bypassing request must not store its response")

			cached, _ = get(context.Background())
			require.False(t, cached)
			cached, body := get(context.Background())
			require.True(t, cached)

			o.mu.Lock()
			o.version++
			o.mu.Unlock()

			cached, fresh := get(bypass)
			assert.False(t, cached, "a bypassing request must not read the cache")
			assert.NotEqual(t, body, fresh)

			cached, again := get(context.Background())
			assert.True(t, cached)
			assert.Equal(t, body, again, "a bypassing request must not replace the stored entry")
			assert.Equal(t, 3, o.getsFor("/r"))
		})
	}
}

func TestContextWithoutCacheSkipsCoalescing(t *testing.T) {
	o := &featOrigin{arrived: make(chan struct{}, 2), release: make(chan struct{})}
	u := newFeatOrigin(t, o) + "/r"
	c := fastClient(WithETagCache(NewMemoryCache(10), WithCoalescing()))
	ctx := ContextWithoutCache(context.Background())

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			resp, err := c.GetWithContext(ctx, u)
			if assert.NoError(t, err) {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		})
	}

	for range 2 {
		select {
		case <-o.arrived:
		case <-time.After(time.Second):
			t.Fatal("the two bypassing requests were coalesced into one")
		}
	}

	close(o.release)
	wg.Wait()
	assert.Equal(t, 2, o.getsFor("/r"))
}

func TestOnlyIfCached(t *testing.T) {
	tests := []struct {
		name      string
		cc        string
		opts      []CacheOption
		method    string
		reqCC     string
		prime     bool
		age       time.Duration
		wantCode  int
		wantCache string
	}{
		{name: "no entry", wantCode: http.StatusGatewayTimeout},
		{name: "fresh entry", prime: true, wantCode: http.StatusOK, wantCache: "HIT"},
		{name: "fresh entry without WithFreshness", prime: true, opts: []CacheOption{}, wantCode: http.StatusOK, wantCache: "HIT"},
		{name: "fresh entry, no-cache", prime: true, reqCC: "no-cache", wantCode: http.StatusGatewayTimeout},
		{name: "stale entry", cc: "max-age=1", prime: true, age: 2 * time.Second, wantCode: http.StatusGatewayTimeout},
		{name: "stale entry within stale-if-error", cc: "max-age=1, stale-if-error=60", prime: true, age: 2 * time.Second,
			opts: []CacheOption{WithFreshness(), WithStaleIfError(0)}, wantCode: http.StatusOK, wantCache: "STALE"},
		{name: "stale entry within stale-while-revalidate", cc: "max-age=1, stale-while-revalidate=60", prime: true,
			age: 2 * time.Second, opts: []CacheOption{WithStaleWhileRevalidate(0)}, wantCode: http.StatusOK, wantCache: "STALE"},
		{name: "uncacheable request", method: http.MethodPost, wantCode: http.StatusGatewayTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{cc: tt.cc}
			u := newFeatOrigin(t, o) + "/r"

			opts := tt.opts
			if opts == nil {
				opts = []CacheOption{WithFreshness()}
			}

			breaker := &recordingBreaker{}

			var attempts atomic.Int32

			c := fastClient(WithRetryMax(3), WithRetryNonIdempotent(true), countingHook(&attempts),
				WithCircuitBreaker(breaker), WithETagCache(NewMemoryCache(10), opts...))
			clk := newFakeClock()

			c.HTTPClient.Transport.(*cacheTransport).now = clk.now
			if tt.prime {
				featDo(t, c, http.MethodGet, u)
				clk.advance(tt.age)
			}

			hits := o.totalGets()

			attempts.Store(0)

			unsafeBefore := o.unsafeCount()
			outcomes := len(breaker.outcomes())

			method := cmpOr(tt.method, http.MethodGet)
			resp, _ := featDo(t, c, method, u, "Cache-Control", strings.TrimPrefix(tt.reqCC+", only-if-cached", ", "))
			assert.Equal(t, tt.wantCode, resp.StatusCode)
			assert.Equal(t, tt.wantCache, resp.Header.Get("X-Cache"))
			assert.Equal(t, hits, o.totalGets(), "only-if-cached must never reach the origin")
			assert.Equal(t, unsafeBefore, o.unsafeCount(), "only-if-cached must never reach the origin")
			assert.Equal(t, int32(1), attempts.Load(), "the client must make exactly one attempt")
			assert.Len(t, breaker.outcomes(), outcomes, "the breaker must not be asked about a request that can't reach the network")
		})
	}
}

func TestCacheVaryMarkerKeepsEarlierVariants(t *testing.T) {
	u, hits := varyServer(t, "Accept-Language")

	hc, _, clk := semClient(NewMemoryCache(10), WithFreshness(), WithCacheKeyFunc(urlKey))
	for _, lang := range []string{"en", "fr", "de", "en", "fr", "de"} {
		_, body := doGet(t, hc, u, "Accept-Language", lang)
		require.Equal(t, "hello-"+lang, body)
		clk.advance(time.Second)
	}

	assert.Equal(t, int32(3), hits.Load(), "each variant should be fetched once")
}

func TestCacheInvalidationDuringInFlightGET(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cc    string
		prime []string
	}{
		{name: "200 stored", cc: "max-age=300", prime: []string{"en", "fr"}},
		{name: "304 refresh", cc: "max-age=0", prime: []string{"en", "fr", "de"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &holdOrigin{cc: tc.cc}
			u := newFeatOrigin(t, o) + "/r"

			c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness(), WithCacheKeyFunc(urlKey)))
			for _, lang := range tc.prime {
				featDo(t, c, http.MethodGet, u, "Accept-Language", lang)
			}

			hold := o.holdNext("de")
			done := goGet(t, c, u, "de")
			recvOrFail(t, o.arrived)

			featDo(t, c, http.MethodPut, u)
			close(hold["de"])
			recvOrFail(t, done)

			before := o.getsFor("fr")
			resp, _ := featDo(t, c, http.MethodGet, u, "Accept-Language", "fr")
			assert.False(t, FromCache(resp), "the fr variant stored before the PUT must not be served again")
			assert.Equal(t, before+1, o.getsFor("fr"))
		})
	}
}

func TestCacheInvalidatedVariantsIgnoreClocks(t *testing.T) {
	t.Run("skewed clocks", func(t *testing.T) {
		u, _ := varyServer(t, "Accept-Language")
		cache := NewMemoryCache(10)
		ahead, _, clkA := semClient(cache, WithFreshness(), WithCacheKeyFunc(urlKey))
		onTime, _, clkB := semClient(cache, WithFreshness(), WithCacheKeyFunc(urlKey))

		clkA.advance(5 * time.Second)
		doGet(t, ahead, u, "Accept-Language", "fr")
		clkA.advance(time.Second)
		clkB.advance(time.Second)
		featDo(t, onTime, http.MethodPut, u)
		clkB.advance(time.Second)
		doGet(t, onTime, u, "Accept-Language", "en")
		resp, _ := doGet(t, onTime, u, "Accept-Language", "fr")
		assert.False(t, FromCache(resp), "the fr variant stored before the PUT must not be served again")
	})
	t.Run("same clock reading", func(t *testing.T) {
		u, _ := varyServer(t, "Accept-Language")
		hc, _, _ := semClient(NewMemoryCache(10), WithFreshness(), WithCacheKeyFunc(urlKey))
		doGet(t, hc, u, "Accept-Language", "fr")
		featDo(t, hc, http.MethodPut, u)
		doGet(t, hc, u, "Accept-Language", "en")
		resp, _ := doGet(t, hc, u, "Accept-Language", "fr")
		assert.False(t, FromCache(resp), "the fr variant stored before the PUT must not be served again")
	})
}

func TestCacheOverlappingVariantFetches(t *testing.T) {
	o := &holdOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness(), WithCacheKeyFunc(urlKey)))
	hold := o.holdNext("en", "fr")
	enDone := goGet(t, c, u, "en")
	recvOrFail(t, o.arrived)
	frDone := goGet(t, c, u, "fr")
	recvOrFail(t, o.arrived)
	close(hold["en"])
	recvOrFail(t, enDone)
	close(hold["fr"])
	recvOrFail(t, frDone)

	for _, lang := range []string{"en", "fr"} {
		resp, body := featDo(t, c, http.MethodGet, u, "Accept-Language", lang)
		assert.True(t, FromCache(resp), lang)
		assert.Equal(t, "hello-"+lang, body)
		assert.Equal(t, 1, o.getsFor(lang), lang)
	}
}

func TestCacheVariantsWithoutGeneration(t *testing.T) {
	u, hits := varyServer(t, "Accept-Language")
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache, WithFreshness(), WithCacheKeyFunc(urlKey))
	ctx := context.Background()
	req, err := http.NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)

	key := urlKey(req)

	for _, lang := range []string{"en", "fr"} {
		doGet(t, hc, u, "Accept-Language", lang)
	}

	require.Equal(t, int32(2), hits.Load())

	for _, k := range []string{key, variantKey(key, []string{"Accept-Language"}, http.Header{"Accept-Language": {"en"}}),
		variantKey(key, []string{"Accept-Language"}, http.Header{"Accept-Language": {"fr"}})} {
		e, ok, err := cache.Get(ctx, k)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotEmpty(t, e.Generation)
		e.Generation = ""
		require.NoError(t, cache.Set(ctx, k, e))
	}

	for _, lang := range []string{"en", "fr", "en", "fr"} {
		_, body := doGet(t, hc, u, "Accept-Language", lang)
		assert.Equal(t, "hello-"+lang, body)
	}

	assert.Equal(t, int32(4), hits.Load(), "each old variant is fetched once more, then served")
}

func TestCacheInvalidationWithContentHeaders(t *testing.T) {
	t.Run("client-wide Content-Type", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		c := fastClient(WithHeader(HeaderContentType, "application/json"), WithETagCache(NewMemoryCache(10), WithFreshness()))
		featDo(t, c, http.MethodGet, u)
		featDo(t, c, http.MethodPut, u)
		resp, body := featDo(t, c, http.MethodGet, u)
		assert.False(t, FromCache(resp))
		assert.Equal(t, "/r v1 ", body)
	})
	t.Run("GET without Content-Type", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
		featDo(t, c, http.MethodGet, u)
		featDo(t, c, http.MethodPut, u, HeaderContentType, "application/json")
		resp, body := featDo(t, c, http.MethodGet, u)
		assert.False(t, FromCache(resp))
		assert.Equal(t, "/r v1 ", body)
	})
	t.Run("PurgeCache of a GET with Content-Type", func(t *testing.T) {
		o := &featOrigin{}
		u := newFeatOrigin(t, o) + "/r"
		c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
		featDo(t, c, http.MethodGet, u, HeaderContentType, "application/json")
		req, err := http.NewRequest(http.MethodGet, u, nil)
		require.NoError(t, err)
		req.Header.Set(HeaderContentType, "application/json")
		require.NoError(t, c.PurgeCache(req))
		resp, _ := featDo(t, c, http.MethodGet, u, HeaderContentType, "application/json")
		assert.False(t, FromCache(resp))
		assert.Equal(t, 2, o.getsFor("/r"))
	})
}

func TestOnlyIfCachedSkipsBreakerAndRateLimiter(t *testing.T) {
	tests := []struct {
		name      string
		opts      []CacheOption
		path      string
		wantCode  int
		wantCache string
	}{
		{name: "fresh entry", opts: []CacheOption{WithFreshness()}, path: "/r", wantCode: http.StatusOK, wantCache: "HIT"},
		{name: "fresh entry without WithFreshness", path: "/r", wantCode: http.StatusOK, wantCache: "HIT"},
		{name: "no entry", path: "/missing", wantCode: http.StatusGatewayTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{}
			u := newFeatOrigin(t, o)
			breaker, limiter := &countingBreaker{}, &blockingLimiter{}
			c := fastClient(WithCircuitBreaker(breaker), WithETagCache(NewMemoryCache(10), tt.opts...))
			featDo(t, c, http.MethodGet, u+"/r")
			breaker.open.Store(true)
			breaker.calls.Store(0)

			c.RateLimiter = limiter
			gets := o.totalGets()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req, err := NewRequestWithContext(ctx, http.MethodGet, u+tt.path, nil)
			require.NoError(t, err)
			req.Header.Set(HeaderCacheControl, "only-if-cached")
			resp, err := c.DoRequest(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			assert.Equal(t, tt.wantCode, resp.StatusCode)
			assert.Equal(t, tt.wantCache, resp.Header.Get(HeaderXCache))
			assert.Zero(t, breaker.calls.Load(), "the breaker must not be asked")
			assert.Zero(t, limiter.waits.Load(), "the rate limiter must not be waited on")
			assert.Equal(t, gets, o.totalGets())
		})
	}
}

func TestOnlyIfCachedOfflineAnswer(t *testing.T) {
	var adding atomic.Bool

	addOnlyIfCached := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if adding.Load() {
				r = r.Clone(r.Context())
				r.Header.Set(HeaderCacheControl, "only-if-cached")
			}

			return next.RoundTrip(r)
		})
	}
	o := &featOrigin{}
	u := newFeatOrigin(t, o)
	breaker := &countingBreaker{}
	c := fastClient(WithRetryMax(3), WithCircuitBreaker(breaker), WithMiddleware(addOnlyIfCached),
		WithETagCache(NewMemoryCache(10)))
	featDo(t, c, http.MethodGet, u+"/r")
	breaker.open.Store(true)
	adding.Store(true)

	resp, err := c.Get(u + "/r")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "HIT", resp.Header.Get(HeaderXCache))

	resp, err = c.Get(u + "/missing")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)
	assert.Equal(t, 1, o.totalGets())
}

func TestCacheBackendsKeepGeneration(t *testing.T) {
	disk, err := NewDiskCache(t.TempDir(), 1<<20)
	require.NoError(t, err)

	for name, cache := range map[string]Cache{
		"memory": NewMemoryCache(10),
		"disk":   disk,
		"redis":  NewRedisCache(newFakeRedis()),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			for key, entry := range map[string]*CachedResponse{
				"marker":  {VaryFields: []string{"Accept-Language"}, Generation: "g1", StoredAt: time.Unix(1, 0)},
				"variant": {StatusCode: http.StatusOK, Body: []byte("x"), Generation: "g1", StoredAt: time.Unix(1, 0)},
			} {
				require.NoError(t, cache.Set(ctx, key, entry))
				got, ok, err := cache.Get(ctx, key)
				require.NoError(t, err)
				require.True(t, ok)
				assert.Equal(t, "g1", got.Generation, key)
			}
		})
	}
}

func TestOnlyIfCachedNeverPassesTheCache(t *testing.T) {
	stripHeader := func(r *http.Request) *http.Request {
		r = r.Clone(r.Context())
		r.Header.Del(HeaderCacheControl)

		return r
	}
	onlyIfCached := func(r *http.Request) bool { return r.Header.Get(HeaderCacheControl) == "only-if-cached" }

	var current *cacheTransport

	middleware := func(change func(*http.Request) *http.Request) Middleware {
		return func(next http.RoundTripper) http.RoundTripper {
			return RoundTripFunc(func(r *http.Request) (*http.Response, error) { return next.RoundTrip(change(r)) })
		}
	}

	tests := []struct {
		name      string
		path      string
		mw        Middleware
		hook      func(*slog.Logger, *http.Request, int)
		want      int
		wantCache string
	}{
		{name: "middleware strips the header", path: "/missing", want: http.StatusGatewayTimeout,
			mw: middleware(stripHeader)},
		{name: "middleware strips the header, fresh entry", path: "/r", want: http.StatusOK, wantCache: "HIT",
			mw: middleware(stripHeader)},
		{name: "middleware adds ContextWithoutCache", path: "/r", want: http.StatusGatewayTimeout,
			mw: middleware(func(r *http.Request) *http.Request {
				if onlyIfCached(r) {
					r = r.WithContext(ContextWithoutCache(r.Context()))
				}

				return r
			})},
		{name: "middleware adds no-store", path: "/r", want: http.StatusGatewayTimeout,
			mw: middleware(func(r *http.Request) *http.Request {
				if onlyIfCached(r) {
					r = r.Clone(r.Context())
					r.Header.Set(HeaderCacheControl, "no-store")
				}

				return r
			})},
		{name: "middleware retries the 504 without the header", path: "/missing", want: http.StatusGatewayTimeout,
			mw: func(next http.RoundTripper) http.RoundTripper {
				return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
					resp, err := next.RoundTrip(r)
					if err != nil || resp.StatusCode != http.StatusGatewayTimeout {
						return resp, err
					}

					resp.Body.Close()

					return next.RoundTrip(stripHeader(r))
				})
			}},
		{name: "cache turned off meanwhile", path: "/r", want: http.StatusGatewayTimeout,
			mw: middleware(func(r *http.Request) *http.Request {
				if onlyIfCached(r) {
					current.bypass.Store(true)
				}

				return r
			})},
		{name: "RequestLogHook deletes the header", path: "/missing", want: http.StatusGatewayTimeout,
			hook: func(_ *slog.Logger, r *http.Request, _ int) { r.Header.Del(HeaderCacheControl) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := &featOrigin{}
			u := newFeatOrigin(t, o)
			breaker, limiter := &countingBreaker{}, &blockingLimiter{}
			c := fastClient(WithMiddleware(tt.mw), WithCircuitBreaker(breaker), WithETagCache(NewMemoryCache(10)))
			current = c.HTTPClient.Transport.(*cacheTransport)
			featDo(t, c, http.MethodGet, u+"/r")
			breaker.open.Store(true)
			breaker.calls.Store(0)

			c.RateLimiter = limiter
			c.RequestLogHook = tt.hook

			var infos []AttemptInfo

			c.AttemptHook = func(_ context.Context, i AttemptInfo) { infos = append(infos, i) }
			gets := o.totalGets()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, u+tt.path, nil)
			require.NoError(t, err)
			req.Header.Set(HeaderCacheControl, "only-if-cached")
			resp, err := c.Do(req)
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, tt.want, resp.StatusCode)
			assert.Equal(t, tt.wantCache, resp.Header.Get(HeaderXCache))
			assert.Equal(t, gets, o.totalGets(), "the origin must not be asked")
			assert.Zero(t, breaker.calls.Load())
			assert.Zero(t, limiter.waits.Load())
			require.Len(t, infos, 1)
			assert.False(t, infos[0].Sent)
			assert.True(t, infos[0].FromCache)
		})
	}
}

func TestOnlyIfCachedAppliesToItsOwnCache(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o)
	other := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10))}

	var sideStatus int

	side := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			sreq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u+"/side", nil)
			if err != nil {
				return nil, err
			}

			sresp, err := other.Do(sreq)
			if err != nil {
				return nil, err
			}

			sresp.Body.Close()
			sideStatus = sresp.StatusCode

			return next.RoundTrip(r)
		})
	}
	c := fastClient(WithMiddleware(side), WithETagCache(NewMemoryCache(10)))
	req, err := http.NewRequest(http.MethodGet, u+"/missing", nil)
	require.NoError(t, err)
	req.Header.Set(HeaderCacheControl, "only-if-cached")
	resp, err := c.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode, "the Client's cache answers only-if-cached")
	assert.Equal(t, http.StatusOK, sideStatus, "the other cache must send its request on")
	assert.Equal(t, 1, o.totalGets(), "only the side request reaches the origin")
}

func TestPurgeCacheWithUnsafeRequest(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	mem := NewMemoryCache(10)
	c := fastClient(WithETagCache(mem, WithFreshness()))
	featDo(t, c, http.MethodGet, u)
	featDo(t, c, http.MethodGet, u, HeaderContentType, "application/json")
	require.Equal(t, 2, entryCount(mem))

	req, err := http.NewRequest(http.MethodPost, u, strings.NewReader(`{"a":1}`))
	require.NoError(t, err)
	req.Header.Set(HeaderContentType, "application/json")
	require.NoError(t, c.PurgeCache(req))
	assert.Zero(t, entryCount(mem))
	resp, _ := featDo(t, c, http.MethodGet, u)
	assert.False(t, FromCache(resp))
}

func TestDiskCacheGetKeepsEntryAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	d, err := NewDiskCache(dir, 0)
	require.NoError(t, err)

	entry := &CachedResponse{StatusCode: http.StatusOK, Body: make([]byte, 100), StoredAt: time.Unix(1, 0)}
	for _, key := range []string{"read", "unread"} {
		require.NoError(t, d.Set(ctx, key, entry))
	}

	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(d.path(hashCacheKey("read")), old, old.Add(-time.Minute)))
	require.NoError(t, os.Chtimes(d.path(hashCacheKey("unread")), old, old))
	_, ok, err := d.Get(ctx, "read")
	require.NoError(t, err)
	require.True(t, ok)

	d.mu.Lock()
	size := d.bytes / 2
	d.mu.Unlock()
	d, err = NewDiskCache(dir, 2*size)
	require.NoError(t, err)
	require.NoError(t, d.Set(ctx, "new", entry))
	_, ok, err = d.Get(ctx, "read")
	require.NoError(t, err)
	assert.True(t, ok, "the entry read last must outlive the one never read")
	_, ok, err = d.Get(ctx, "unread")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestRedisCacheRenewsVaryMarkerTTL(t *testing.T) {
	o := &featOrigin{vary: HeaderAccept, cc: "max-age=0"}
	u := newFeatOrigin(t, o) + "/r"
	rdb := &expiringRedis{fakeRedis: newFakeRedis()}

	const ttl = time.Hour

	rc := NewRedisCache(rdb, WithRedisTTL(ttl))
	hc, _, _ := semClient(rc, WithCacheKeyFunc(urlKey))
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/plain")
	req, err := http.NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)

	markerKey := rc.redisKey(urlKey(req))
	assert.NotContains(t, rdb.expired, markerKey, "a new marker is written, not renewed")
	marker := slices.Clone(rdb.data[markerKey])
	rdb.ttls[markerKey] = time.Minute

	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/html")
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/plain")

	renewals := slices.DeleteFunc(slices.Clone(rdb.expired), func(k string) bool { return k != markerKey })
	assert.Equal(t, []string{markerKey, markerKey}, renewals)
	assert.Equal(t, ttl, rdb.ttls[markerKey])
	assert.Equal(t, marker, rdb.data[markerKey], "the marker's value is never rewritten")
}

func TestJarCookiesNotDuplicatedByMiddleware(t *testing.T) {
	var (
		mu      sync.Mutex
		cookies []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		cookies = append(cookies, strings.Join(r.Header.Values(HeaderCookie), "|"))
		mu.Unlock()
		w.Header().Set(HeaderCacheControl, "max-age=300")
		w.Header().Set(HeaderETag, `"e"`)
		_, _ = io.WriteString(w, "x")
	}))
	t.Cleanup(srv.Close)

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	su, err := url.Parse(srv.URL)
	require.NoError(t, err)
	jar.SetCookies(su, []*http.Cookie{{Name: "sid", Value: "1", Path: "/"}})

	twice := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && r.Header.Get(HeaderCacheControl) == "no-cache" {
				if resp, err := next.RoundTrip(r); err == nil {
					drainBody(resp.Body)
				}
			}

			return next.RoundTrip(r)
		})
	}
	mem := NewMemoryCache(10)
	c := fastClient(WithMiddleware(twice), WithETagCache(mem, WithFreshness()))
	c.HTTPClient.Jar = jar

	resp, _ := featDo(t, c, http.MethodGet, srv.URL+"/r", HeaderCacheControl, "no-cache")
	assert.False(t, FromCache(resp))
	mu.Lock()
	assert.Equal(t, []string{"sid=1", "sid=1"}, cookies)
	mu.Unlock()
	require.Equal(t, 1, entryCount(mem))

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/r", nil)
	require.NoError(t, err)
	req.Header.Set(HeaderCacheControl, "no-cache")
	require.NoError(t, c.PurgeCache(req))
	assert.Zero(t, entryCount(mem))
}

func TestStaleIfErrorDrainBounded(t *testing.T) {
	var fail atomic.Bool

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.Header().Set(HeaderContentLength, "100")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "partial")
			w.(http.Flusher).Flush()

			select {
			case <-release:
			case <-r.Context().Done():
			}

			return
		}

		w.Header().Set(HeaderCacheControl, "max-age=0")
		w.Header().Set(HeaderETag, `"a"`)
		_, _ = io.WriteString(w, "ok")
	}))

	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithStaleIfError(time.Hour))}
	resp, err := hc.Get(srv.URL)
	require.NoError(t, err)

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	fail.Store(true)

	for _, limit := range []time.Duration{0, 3 * errorBodyReadTimeout} {
		ctx := context.Background()

		if limit > 0 {
			var cancel context.CancelFunc

			ctx, cancel = context.WithTimeout(ctx, limit)
			defer cancel()
		}

		staleWithin(t, hc, ctx, srv.URL)
	}
}

func TestRedisCacheHangingExpireCoolsOff(t *testing.T) {
	o := &featOrigin{cc: "max-age=0"}
	u := newFeatOrigin(t, o) + "/r"
	rdb := &hangingExpireRedis{expiringRedis: &expiringRedis{fakeRedis: newFakeRedis()}}

	hc, ct, _ := semClient(NewRedisCache(rdb), WithCacheBackendTimeout(20*time.Millisecond))
	for range cacheBackendCoolOffAfter {
		require.False(t, ct.backendDown(context.Background()), "cool-off too early")
		featDo(t, hc, http.MethodGet, u)
	}

	assert.True(t, ct.backendDown(context.Background()), "no cool-off after %d renewals timed out", cacheBackendCoolOffAfter)
}

func TestRedisCacheRenewalThroughWrapper(t *testing.T) {
	o := &featOrigin{vary: HeaderAccept, cc: "max-age=0"}
	u := newFeatOrigin(t, o) + "/r"
	rdb := &expiringRedis{fakeRedis: newFakeRedis()}
	rc := NewRedisCache(rdb, WithRedisTTL(time.Hour))
	hc, _, _ := semClient(wrappedCache{rc}, WithCacheKeyFunc(urlKey))
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/plain")
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/html")
	req, err := http.NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)
	assert.Contains(t, rdb.expired, rc.redisKey(urlKey(req)), "the marker")
	assert.Contains(t, rdb.expired, rc.redisKey(urlGenerationKey(req)), "the URL generation record")
}

func TestRedisCacheRenewUnsupported(t *testing.T) {
	ctx := context.Background()
	assert.ErrorIs(t, NewRedisCache(newFakeRedis()).Renew(ctx, "k"), errors.ErrUnsupported)
	rdb := &expiringRedis{fakeRedis: newFakeRedis()}
	assert.ErrorIs(t, NewRedisCache(rdb, WithRedisTTL(0)).Renew(ctx, "k"), errors.ErrUnsupported)
	assert.NoError(t, NewRedisCache(rdb).Renew(ctx, "k"))
}

type featOrigin struct {
	mu      sync.Mutex
	version int
	gets    map[string]int
	unsafe  int
	status  int
	header  http.Header
	vary    string
	maxAge  string
	cc      string
	arrived chan struct{}
	release chan struct{}
}

func (o *featOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		o.mu.Lock()
		o.unsafe++

		status := cmpOr(o.status, http.StatusNoContent)
		if status < 400 {
			o.version++
		}

		for k, vs := range o.header {
			w.Header()[k] = vs
		}
		o.mu.Unlock()
		w.WriteHeader(status)

		return
	}

	o.mu.Lock()
	if o.gets == nil {
		o.gets = map[string]int{}
	}

	o.gets[r.URL.Path]++
	version, vary, arrived, release := o.version, o.vary, o.arrived, o.release
	cc := cmpOr(o.cc, "max-age="+cmpOr(o.maxAge, "300"))
	o.mu.Unlock()

	if arrived != nil {
		arrived <- struct{}{}

		select {
		case <-release:
		case <-time.After(2 * time.Second):
		}
	}

	w.Header().Set("Cache-Control", cc)
	w.Header().Set("ETag", fmt.Sprintf(`"v%d"`, version))

	if vary != "" {
		w.Header().Set("Vary", vary)
	}

	fmt.Fprintf(w, "%s v%d %s", r.URL.Path, version, r.Header.Get(vary))
}

func cmpOr[T comparable](v, fallback T) T {
	var zero T
	if v == zero {
		return fallback
	}

	return v
}

//nolint:unparam // The path is a parameter so call sites name the resource they count.
func (o *featOrigin) getsFor(p string) int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.gets[p]
}

func (o *featOrigin) unsafeCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.unsafe
}

func (o *featOrigin) totalGets() int {
	o.mu.Lock()
	defer o.mu.Unlock()

	n := 0
	for _, c := range o.gets {
		n += c
	}

	return n
}

func newFeatOrigin(t *testing.T, o http.Handler) string {
	t.Helper()

	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)

	return srv.URL
}

func featTransport(cache Cache, opts ...CacheOption) *http.Client {
	return &http.Client{
		Transport:     NewCacheTransport(nil, cache, append([]CacheOption{WithFreshness()}, opts...)...),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func featDo(t *testing.T, hc interface {
	Do(*http.Request) (*http.Response, error)
}, method, rawURL string, header ...string) (*http.Response, string) {
	t.Helper()

	var body io.Reader
	if method != http.MethodGet && method != http.MethodHead {
		body = strings.NewReader(`{"a":1}`)
	}

	req, err := http.NewRequest(method, rawURL, body)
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

type failingDeleteCache struct {
	*MemoryCache
	getErr, deleteErr error
	deletes           atomic.Int32
}

func (c *failingDeleteCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if c.getErr != nil {
		return nil, false, c.getErr
	}

	return c.MemoryCache.Get(ctx, key)
}

func (c *failingDeleteCache) Delete(ctx context.Context, key string) error {
	c.deletes.Add(1)

	if c.deleteErr != nil {
		return c.deleteErr
	}

	return c.MemoryCache.Delete(ctx, key)
}

func urlKey(r *http.Request) string { return r.Method + " " + r.URL.String() }

type scanRedis struct {
	*fakeRedis
	matches []string
}

func (s *scanRedis) Scan(_ context.Context, match string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.matches = append(s.matches, match)

	var keys []string

	for k := range s.data {
		if ok, _ := path.Match(match, k); ok {
			keys = append(keys, k)
		}
	}

	return keys, nil
}

type holdOrigin struct {
	mu      sync.Mutex
	cc      string
	gets    map[string]int
	hold    map[string]chan struct{}
	arrived chan string
}

func (o *holdOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	lang := r.Header.Get("Accept-Language")

	o.mu.Lock()
	if o.gets == nil {
		o.gets = map[string]int{}
	}

	o.gets[lang]++
	hold, arrived := o.hold[lang], o.arrived
	cc := cmpOr(o.cc, "max-age=300")
	o.mu.Unlock()

	if hold != nil {
		arrived <- lang

		<-hold
	}

	w.Header().Set(HeaderCacheControl, cc)
	w.Header().Set(HeaderETag, `"v0"`)
	w.Header().Set(HeaderVary, "Accept-Language")

	if r.Header.Get(HeaderIfNoneMatch) == `"v0"` {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	fmt.Fprint(w, "hello-"+lang)
}

func (o *holdOrigin) holdNext(langs ...string) map[string]chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.hold, o.arrived = map[string]chan struct{}{}, make(chan string, len(langs))
	for _, lang := range langs {
		o.hold[lang] = make(chan struct{})
	}

	return o.hold
}

func (o *holdOrigin) getsFor(lang string) int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.gets[lang]
}

func recvOrFail[T any](t *testing.T, ch <-chan T) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}

func goGet(t *testing.T, c *Client, u, lang string) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)

		req, err := http.NewRequest(http.MethodGet, u, nil)
		if !assert.NoError(t, err) {
			return
		}

		req.Header.Set("Accept-Language", lang)

		resp, err := c.Do(req)
		if !assert.NoError(t, err) {
			return
		}

		_, err = io.Copy(io.Discard, resp.Body)
		assert.NoError(t, err)
		resp.Body.Close()
	}()

	return done
}

type countingBreaker struct {
	open  atomic.Bool
	calls atomic.Int32
}

func (b *countingBreaker) Allow(*http.Request) (func(*http.Response, error), error) {
	b.calls.Add(1)

	if b.open.Load() {
		return nil, ErrCircuitOpen
	}

	return func(*http.Response, error) {}, nil
}

type blockingLimiter struct{ waits atomic.Int32 }

func (l *blockingLimiter) Wait(ctx context.Context, _ *http.Request) error {
	l.waits.Add(1)
	<-ctx.Done()

	return ctx.Err()
}

func (l *blockingLimiter) Update(*http.Request, *http.Response) {}

type expiringRedis struct {
	*fakeRedis
	expired []string
}

func (f *expiringRedis) Expire(_ context.Context, key string, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.expired = append(f.expired, key)
	if _, ok := f.data[key]; ok {
		f.ttls[key] = ttl
	}

	return nil
}

func staleWithin(t *testing.T, hc *http.Client, ctx context.Context, url string) {
	t.Helper()

	start := time.Now()
	done := make(chan *http.Response, 1)

	go func() {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		assert.NoError(t, err)
		resp, err := hc.Do(req)
		assert.NoError(t, err)

		done <- resp
	}()

	select {
	case resp := <-done:
		require.NotNil(t, resp)
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		assert.Equal(t, "ok", string(b))
		assert.Equal(t, "STALE", resp.Header.Get(HeaderXCache))
	case <-time.After(errorBodyReadTimeout + 2*time.Second):
		require.FailNow(t, "the cache is still draining the stalled 5xx")
	}

	assert.Less(t, time.Since(start), errorBodyReadTimeout+timingSlack)
}

type hangingExpireRedis struct {
	*expiringRedis
}

func (f *hangingExpireRedis) Expire(ctx context.Context, _ string, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}

type wrappedCache struct {
	Cache
}

func (w wrappedCache) Renew(ctx context.Context, key string) error {
	r, ok := w.Cache.(CacheRenewer)
	if !ok {
		return errors.ErrUnsupported
	}

	return r.Renew(ctx, key)
}
