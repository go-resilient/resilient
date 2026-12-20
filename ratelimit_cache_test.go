package resilient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientFreshCacheHitsSpendNoQuota(t *testing.T) {
	testCases := []struct {
		name        string
		withBreaker bool
	}{
		{name: "limiter only", withBreaker: false},
		{name: "with breaker", withBreaker: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int64

			m := newMultiHost(t, map[string]http.HandlerFunc{
				"b.test/d": func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					slidingLimit(w, r)
					w.Header().Set("Cache-Control", "max-age=60")
					_, _ = io.WriteString(w, "hi")
				},
			})
			l := NewHeaderRateLimiter(WithMaxWait(0))

			opts := []Option{WithRateLimiter(l), WithRetryMax(0), WithETagCache(NewMemoryCache(100), WithFreshness())}
			if tc.withBreaker {
				opts = append(opts, WithCircuitBreaker(NewCircuitBreaker()))
			}

			c := m.client(opts...)
			getN(t, c.Get, "http://b.test/d", 300, &hits)
			assert.Equal(t, int64(1), hits.Load(), "server hits")
			assert.Equal(t, int64(0), limiterInFlight(l, "http://b.test"), "inFlight after every request was answered")
		})
	}
}

func TestClientFreshCacheHitDoesNotBlock(t *testing.T) {
	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			slidingLimit(w, r)
			w.Header().Set("Cache-Control", "max-age=60")
			_, _ = io.WriteString(w, "hi")
		},
	})
	c := m.client(WithRateLimiter(NewHeaderRateLimiter()), WithRetryMax(0), WithTimeout(3*time.Second),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	start := time.Now()

	getN(t, c.Get, "http://b.test/d", 150, &hits)
	assert.LessOrEqual(t, time.Since(start), 2*time.Second, "150 cached GETs should take well under the quota's reset")
}

func TestClient304RevalidationIsLiveReport(t *testing.T) {
	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			slidingLimit(w, r)
			w.Header().Set("ETag", `"v1"`)

			if r.Header.Get("If-None-Match") == `"v1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}

			_, _ = io.WriteString(w, "hi")
		},
	})
	l := NewHeaderRateLimiter(WithMaxWait(0))
	c := m.client(WithRateLimiter(l), WithRetryMax(0), WithETagCache(NewMemoryCache(100)))
	getN(t, c.Get, "http://b.test/d", 300, &hits)
	assert.Equal(t, int64(300), hits.Load(), "server hits (every GET revalidates)")
	assert.Equal(t, int64(0), limiterInFlight(l, "http://b.test"), "inFlight")
}

func TestClientNotSentAttemptRefundsQuota(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			fixedWindow(w, 3, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	failToken := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("X-Fail") != "" {
				return nil, fmt.Errorf("%w: token", ErrRequestNotSent)
			}

			return next.RoundTrip(r)
		})
	}
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0), WithMiddleware(failToken))
	notSent := func(i int) {
		t.Helper()

		req, err := NewRequest(http.MethodGet, "http://b.test/d", nil)
		require.NoError(t, err)
		req.Header.Set("X-Fail", "1")

		resp, err := c.DoRequest(req)
		if err == nil {
			drainBody(resp.Body)
		}

		require.Error(t, err, "failing call %d", i)
		require.ErrorIs(t, err, ErrRequestNotSent, "failing call %d", i)
		require.NotErrorIs(t, err, ErrRateLimited, "failing call %d: want only ErrRequestNotSent", i)
	}

	fetchErr(t, c.Get, "http://b.test/d")

	for i := range 3 {
		notSent(i)
		fetchErr(t, c.Get, "http://b.test/d")
	}

	_ = wantRateLimited(t, c.Get, "http://b.test/d")
	assert.Equal(t, int64(4), hits.Load(), "server hits")
}

func TestClientStandardClientCachedHopSpendsNoQuota(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/s": slidingRedirect("http://b.test/d"),
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			fixedWindow(w, 3, resetAt)
			w.Header().Set("Cache-Control", "max-age=60")
			_, _ = io.WriteString(w, "hi")
		},
	})
	l := NewHeaderRateLimiter(WithMaxWait(0))
	sc := m.client(WithRateLimiter(l), WithRetryMax(0), WithETagCache(NewMemoryCache(100), WithFreshness())).StandardClient()
	getN(t, sc.Get, "http://a.test/s", 50, &hits)
	assert.Equal(t, int64(1), hits.Load(), "b.test hits")

	for _, h := range []string{"http://a.test", "http://b.test"} {
		assert.Equal(t, int64(0), limiterInFlight(l, h), "%s inFlight", h)
	}
}

func TestClient304RevalidationSpendsQuota(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("ETag", `"v1"`)

			if r.Header.Get("If-None-Match") == `"v1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}

			fixedWindow(w, 3, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0), WithETagCache(NewMemoryCache(100)))
	fetchErr(t, c.Get, "http://b.test/d")
	getN(t, c.Get, "http://b.test/d", 3, &hits)
	_ = wantRateLimited(t, c.Get, "http://b.test/d")
	assert.Equal(t, int64(4), hits.Load(), "server hits")
}

func TestClientRedirectToCachedTargetChargesOrigin(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/q": func(w http.ResponseWriter, r *http.Request) {
			fixedWindow(w, 3, resetAt)
			_, _ = io.WriteString(w, "q")
		},
		"a.test/s": redirectTo("http://b.test/d", http.StatusFound),
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "max-age=60")
			_, _ = io.WriteString(w, "hi")
		},
	})
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	fetchErr(t, c.Get, "http://a.test/q")

	var none atomic.Int64
	getN(t, c.Get, "http://a.test/s", 3, &none)
	err := wantRateLimited(t, c.Get, "http://a.test/s")
	assert.ErrorContains(t, err, "http://a.test", "want the refusal on a.test")
}

func TestClientCustomRateLimiterUnchanged(t *testing.T) {
	rec := &recordingLimiter{}
	wrapped := &wrappedLimiter{HeaderRateLimiter: NewHeaderRateLimiter()}

	testCases := []struct {
		name     string
		limiter  RateLimiter
		recorder *recordingLimiter
	}{
		{name: "custom", limiter: rec, recorder: rec},
		{name: "wrapper embedding HeaderRateLimiter", limiter: wrapped, recorder: &wrapped.rec},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{
				"b.test/d": func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Cache-Control", "max-age=60")
					_, _ = io.WriteString(w, "hi")
				},
			})
			c := m.client(WithRateLimiter(tc.limiter), WithRetryMax(0), WithETagCache(NewMemoryCache(100), WithFreshness()))

			var none atomic.Int64
			getN(t, c.Get, "http://b.test/d", 5, &none)
			tc.recorder.mu.Lock()
			defer tc.recorder.mu.Unlock()

			assert.Equal(t, 5, tc.recorder.waits, "waits")
			assert.Equal(t, 5, tc.recorder.updates, "updates")
			assert.Equal(t, 4, tc.recorder.cached, "cached updates")
		})
	}
}

func TestClientRetriedAttemptsEachSpendOneUnit(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			n := hits.Add(1)

			fixedWindow(w, 4, resetAt)

			if n == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}

			_, _ = io.WriteString(w, "hi")
		},
	})
	l := NewHeaderRateLimiter(WithMaxWait(0))
	c := m.client(WithRateLimiter(l), WithRetryMax(1), WithETagCache(NewMemoryCache(100), WithFreshness()))
	fetchErr(t, c.Get, "http://b.test/d")
	fetchErr(t, c.Get, "http://b.test/d")
	assert.Equal(t, int64(0), limiterInFlight(l, "http://b.test"), "inFlight after the retried request")
	assert.Equal(t, 2, countPassing(t, c.Get, "http://b.test/d", 10), "more requests passed")
}

func TestClientFreshHitWhileHostExhaustedIsServedOffline(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "max-age=60")
			_, _ = io.WriteString(w, "hi")
		},
		"b.test/q": func(w http.ResponseWriter, r *http.Request) {
			fixedWindow(w, 0, resetAt)
			_, _ = io.WriteString(w, "q")
		},
	})
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	fetchErr(t, c.Get, "http://b.test/d")
	fetchErr(t, c.Get, "http://b.test/q")
	_ = wantRateLimited(t, c.Get, "http://b.test/q")
	resp, err := c.Get("http://b.test/d")
	require.NoError(t, err, "GET http://b.test/d, a fresh entry")
	drainBody(resp.Body)
	require.Equal(t, "HIT", resp.Header.Get("X-Cache"), "GET http://b.test/d")
}

func TestClientSyntheticMiddlewareResponseIsCharged(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			fixedWindow(w, 2, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	synthetic := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("X-Synthetic") == "" {
				return next.RoundTrip(r)
			}

			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
		})
	}
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0), WithMiddleware(synthetic),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	fetchErr(t, c.Get, "http://b.test/d")

	syntheticGet := func(url string) (*http.Response, error) {
		req, err := NewRequest(http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("X-Synthetic", "1")

		return c.DoRequest(req)
	}

	var none atomic.Int64
	getN(t, syntheticGet, "http://b.test/d", 2, &none)
	_ = wantRateLimited(t, syntheticGet, "http://b.test/d")
}

func TestClientStandardClientCacheCoalesceBreaker(t *testing.T) {
	var hits atomic.Int64

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/s": slidingRedirect("http://b.test/d"),
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			slidingLimit(w, r)
			w.Header().Set("Cache-Control", "max-age=60")
			time.Sleep(5 * time.Millisecond)

			_, _ = io.WriteString(w, "hi")
		},
	})
	l := NewHeaderRateLimiter(WithMaxWait(0))
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	sc := m.client(WithRateLimiter(l), WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness(), WithCoalescing())).StandardClient()

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for range 20 {
				resp, err := sc.Get("http://a.test/s")
				if !assert.NoError(t, err) {
					return
				}

				drainBody(resp.Body)
			}
		}()
	}

	wg.Wait()

	for _, h := range []string{"http://a.test", "http://b.test"} {
		assert.Equal(t, int64(0), limiterInFlight(l, h), "%s inFlight", h)
	}

	assert.Equal(t, CircuitClosed, cb.State("http://b.test"), "b.test circuit")
}

func TestClientSWRStaleSpendsNoQuota(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var hits, revalidations atomic.Int64

	release := make(chan struct{})

	var once sync.Once

	unblock := func() { once.Do(func() { close(release) }) }
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Cache-Control", "max-age=0, stale-while-revalidate=600")
			w.Header().Set("ETag", `"v1"`)

			if r.Header.Get("If-None-Match") == `"v1"` {
				if revalidations.Add(1) == 1 {
					<-release
				}

				w.WriteHeader(http.StatusNotModified)

				return
			}

			fixedWindow(w, 3, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	t.Cleanup(unblock)

	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0),
		WithETagCache(NewMemoryCache(100), WithFreshness(), WithStaleWhileRevalidate(0)))
	fetchErr(t, c.Get, "http://b.test/d")

	for i := range 50 {
		resp, err := c.Get("http://b.test/d")
		require.NoError(t, err, "request %d (server hits %d)", i, hits.Load())
		drainBody(resp.Body)
		require.Equal(t, "STALE", resp.Header.Get("X-Cache"), "request %d: X-Cache", i)
	}

	eventually(t, func() bool { return revalidations.Load() == 1 }, "the background refresh never reached the server")

	noCache := func(url string) (*http.Response, error) {
		req, err := NewRequest(http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("Cache-Control", "no-cache")

		return c.DoRequest(req)
	}
	assert.Equal(t, 2, countPassing(t, noCache, "http://b.test/d", 10),
		"no-cache requests passed (3 left, 1 spent on the refresh)")
}

func TestClientStaleIfErrorSpendsQuota(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var fail atomic.Bool

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			if fail.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			w.Header().Set("Cache-Control", "max-age=0")
			w.Header().Set("ETag", `"v1"`)
			fixedWindow(w, 2, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0),
		WithETagCache(NewMemoryCache(100), WithFreshness(), WithStaleIfError(time.Hour)))
	fetchErr(t, c.Get, "http://b.test/d")
	fail.Store(true)

	for i := range 2 {
		resp, err := c.Get("http://b.test/d")
		require.NoError(t, err, "request %d", i)
		drainBody(resp.Body)
		require.True(t, IsStale(resp), "request %d: X-Cache = %q, want STALE", i, resp.Header.Get("X-Cache"))
	}

	_ = wantRateLimited(t, c.Get, "http://b.test/other")
	resp, err := c.Get("http://b.test/d")
	require.NoError(t, err, "GET http://b.test/d once refused")
	drainBody(resp.Body)
	require.True(t, IsStale(resp), "X-Cache = %q, want STALE", resp.Header.Get("X-Cache"))
}

func TestClientCoalescedWaitersSpendOneUnit(t *testing.T) {
	resetAt := time.Now().Add(time.Hour).Unix()

	var (
		hits  atomic.Int64
		block atomic.Bool
	)

	release := make(chan struct{})

	var once sync.Once

	unblock := func() { once.Do(func() { close(release) }) }
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"b.test/d": func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)

			if block.Load() {
				<-release
			}

			w.Header().Set("Cache-Control", "no-store")
			fixedWindow(w, 20, resetAt)
			_, _ = io.WriteString(w, "hi")
		},
	})
	t.Cleanup(unblock)

	c := m.client(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(0))), WithRetryMax(0),
		WithETagCache(NewMemoryCache(100), WithCoalescing()))
	co := c.HTTPClient.Transport.(*cacheTransport).next.(*coalescer)
	fetchErr(t, c.Get, "http://b.test/d")
	hits.Store(0)
	block.Store(true)

	var wg sync.WaitGroup

	errs := make(chan error, 10)

	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			resp, err := c.Get("http://b.test/d")
			if err != nil {
				errs <- err
				return
			}

			drainBody(resp.Body)
		}()
	}

	waitParticipants(t, co, 10)
	block.Store(false)
	unblock()
	wg.Wait()
	close(errs)

	for err := range errs {
		assert.NoError(t, err, "coalesced GET")
	}

	require.Equal(t, int64(1), hits.Load(), "server hits for 10 coalesced GETs")
	assert.Equal(t, 19, countPassing(t, c.Get, "http://b.test/d", 30),
		"requests passed after the coalesced ones (20 left, 1 spent)")
}

type recordingLimiter struct {
	mu                     sync.Mutex
	waits, updates, cached int
}

func (r *recordingLimiter) Update(_ *http.Request, resp *http.Response) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.updates++
	if FromCache(resp) {
		r.cached++
	}
}

func (r *recordingLimiter) Wait(context.Context, *http.Request) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.waits++

	return nil
}

type wrappedLimiter struct {
	*HeaderRateLimiter
	rec recordingLimiter
}

func (w *wrappedLimiter) Update(req *http.Request, resp *http.Response) {
	w.rec.Update(req, resp)
	w.HeaderRateLimiter.Update(req, resp)
}

func (w *wrappedLimiter) Wait(ctx context.Context, req *http.Request) error {
	_ = w.rec.Wait(ctx, req)
	return w.HeaderRateLimiter.Wait(ctx, req)
}

func countPassing(t *testing.T, get func(string) (*http.Response, error), url string, limit int) int {
	t.Helper()

	for i := range limit {
		resp, err := get(url)
		if err != nil {
			require.ErrorIs(t, err, ErrRateLimited, "request %d", i)
			return i
		}

		drainBody(resp.Body)
	}

	require.FailNowf(t, "no refusal", "%d requests passed, want a refusal", limit)

	return limit
}

func fixedWindow(w http.ResponseWriter, rem int, resetAt int64) {
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(rem))
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt, 10))
}

func getN(t *testing.T, get func(string) (*http.Response, error), url string, n int, hits *atomic.Int64) {
	t.Helper()

	for i := range n {
		resp, err := get(url)
		require.NoError(t, err, "request %d (server hits %d)", i, hits.Load())
		drainBody(resp.Body)
	}
}

func limiterInFlight(l *HeaderRateLimiter, host string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()

	if h := l.hosts[host]; h != nil {
		return h.inFlight
	}

	return 0
}

func wantRateLimited(t *testing.T, get func(string) (*http.Response, error), url string) error {
	t.Helper()

	resp, err := get(url)
	if err == nil {
		drainBody(resp.Body)
		require.FailNowf(t, "not rate limited", "GET %s: status %d, want ErrRateLimited", url, resp.StatusCode)
	}

	require.ErrorIs(t, err, ErrRateLimited, "GET %s", url)

	return err
}
