package resilient

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStaleIfErrorCountsAsFailure(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	cb := NewCircuitBreaker(WithFailureThreshold(3))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithStaleIfError(time.Hour)))
	wantXCache(t, c, srv.URL+"/cached", "cached", "")
	o.fail.Store(true)

	for range 3 {
		wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	}

	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit after 3 stale-if-error answers to 503s")

	hits := o.hits.Load()

	wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	require.Equal(t, hits, o.hits.Load(), "requests sent by the 4th GET")

	_, err := c.Get(srv.URL + "/uncached")
	require.ErrorIs(t, err, ErrCircuitOpen, "a GET the cache can't answer")
}

func TestInterleavedStaleDoesNotResetFailures(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	cb := NewCircuitBreaker(WithFailureThreshold(3))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithStaleIfError(time.Hour)))
	wantXCache(t, c, srv.URL+"/cached", "cached", "")
	o.fail.Store(true)
	fail503(t, c, srv.URL+"/bad")
	wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	fail503(t, c, srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit after 3 consecutive 503s (one masked by a stale answer)")
}

func TestFreshHitDoesNotCloseHalfOpenCircuit(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	clk := newFakeClock()
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	cb.now = clk.now
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, srv.URL+"/fresh", "fresh", "")
	fail503(t, c, srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit")
	clk.advance(31 * time.Second)

	before := o.hits.Load()

	wantXCache(t, c, srv.URL+"/fresh", "fresh", "HIT")
	require.Equal(t, int32(0), o.hits.Load()-before, "requests sent by a fresh HIT")
	require.Equal(t, CircuitHalfOpen, cb.State(srv.URL),
		"circuit after a fresh HIT, want still half-open: the server was not asked")
	fail503(t, c, srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit after a failed probe")
}

func TestFreshHitDoesNotResetFailures(t *testing.T) {
	_, srv := newOutcomeOrigin(t)
	cb := NewCircuitBreaker(WithFailureThreshold(3))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, srv.URL+"/fresh", "fresh", "")
	fail503(t, c, srv.URL+"/bad")
	fail503(t, c, srv.URL+"/bad")
	wantXCache(t, c, srv.URL+"/fresh", "fresh", "HIT")
	fail503(t, c, srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit, want open: a fresh HIT says nothing about the server")
}

func TestRevalidatedHitCountsAsSuccess(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	cb := NewCircuitBreaker(WithFailureThreshold(3))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100)))
	wantXCache(t, c, srv.URL+"/cached", "cached", "")
	fail503(t, c, srv.URL+"/bad")
	fail503(t, c, srv.URL+"/bad")

	before := o.hits.Load()

	wantXCache(t, c, srv.URL+"/cached", "cached", "HIT")
	require.NotEqual(t, before, o.hits.Load(), "the HIT was not revalidated with the server")
	fail503(t, c, srv.URL+"/bad")
	fail503(t, c, srv.URL+"/bad")
	require.Equal(t, CircuitClosed, cb.State(srv.URL),
		"circuit, want closed: the server answered the 304, resetting the count")
}

func TestCustomBreakerSeesCacheOutcomes(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	cb := &recordingBreaker{}
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness(), WithStaleIfError(time.Hour)))
	wantXCache(t, c, srv.URL+"/fresh", "fresh", "")
	wantXCache(t, c, srv.URL+"/cached", "cached", "")

	wantXCache(t, c, srv.URL+"/fresh", "fresh", "HIT")
	got := cb.last(t)
	assert.Zero(t, got.status, "fresh HIT: want no response")
	assert.ErrorIs(t, got.err, ErrRequestNotSent, "fresh HIT")

	o.fail.Store(true)
	wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	got = cb.last(t)
	assert.Equal(t, http.StatusServiceUnavailable, got.status, "stale-if-error: want the masked 503")
	assert.NoError(t, got.err, "stale-if-error")
}

func TestCustomBreakerSeesMaskedTransportError(t *testing.T) {
	_, srv := newOutcomeOrigin(t)

	var down atomic.Bool

	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)

	hc := &http.Client{Transport: RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if down.Load() {
			return nil, errBoom
		}

		return base.RoundTrip(r)
	})}
	cb := &recordingBreaker{}
	c := fastClient(WithRetryMax(0), WithHTTPClient(hc), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithStaleIfError(time.Hour)))
	wantXCache(t, c, srv.URL+"/cached", "cached", "")
	down.Store(true)
	wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	got := cb.last(t)
	assert.Zero(t, got.status, "want no response")
	assert.ErrorIs(t, got.err, errBoom, "want the masked transport error")
}

func TestCustomBreakerSeesMaskedAttemptTimeout(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	base := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(base.CloseIdleConnections)

	hc := &http.Client{Transport: RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		resp, err := base.RoundTrip(r)
		if err != nil && r.Context().Err() != nil {
			return nil, r.Context().Err()
		}

		return resp, err
	})}
	cb := &recordingBreaker{}
	c := fastClient(WithRetryMax(0), WithHTTPClient(hc), WithAttemptTimeout(50*time.Millisecond),
		WithCircuitBreaker(cb), WithETagCache(NewMemoryCache(100), WithStaleIfError(time.Hour)))
	wantXCache(t, c, srv.URL+"/cached", "cached", "")
	o.hang.Store(true)
	wantXCache(t, c, srv.URL+"/cached", "cached", "STALE")
	got := cb.last(t)
	assert.Zero(t, got.status, "want no response")
	assert.ErrorIs(t, got.err, ErrAttemptTimeout, "want the masked timeout as ErrAttemptTimeout")
}

func TestBackgroundRevalidationDoesNotReport(t *testing.T) {
	o, srv := newOutcomeOrigin(t)
	cb := &recordingBreaker{}
	waitForRefresh := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(r)
			if IsStale(resp) {
				select {
				case <-o.swrSeen:
				case <-time.After(2 * time.Second):
					assert.Fail(t, "the background refresh never reached the server")
				}
			}

			return resp, err
		})
	}
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithMiddleware(waitForRefresh),
		WithETagCache(NewMemoryCache(100), WithStaleWhileRevalidate(time.Hour)))
	wantXCache(t, c, srv.URL+"/swr", "swr", "")
	wantXCache(t, c, srv.URL+"/swr", "swr", "STALE")
	c.HTTPClient.Transport.(*cacheTransport).wg.Wait()

	got := cb.outcomes()
	require.Len(t, got, 2, "done calls for 2 attempts")
	assert.Equal(t, http.StatusOK, got[0].status, "first fetch")
	assert.NoError(t, got[0].err, "first fetch")
	assert.Zero(t, got[1].status, "stale-while-revalidate: want no response")
	assert.ErrorIs(t, got[1].err, ErrRequestNotSent, "stale-while-revalidate")
}

func TestRedirectToFreshHitCountsAsSent(t *testing.T) {
	_, srv := newOutcomeOrigin(t)
	cb := &recordingBreaker{}
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, srv.URL+"/redirect", "fresh", "")
	wantXCache(t, c, srv.URL+"/redirect", "fresh", "HIT")
	got := cb.last(t)
	assert.Equal(t, http.StatusOK, got.status, "the server answered the redirect")
	assert.NoError(t, got.err, "the server answered the redirect")
}

func TestUpstreamXCacheHitCountsAsSuccess(t *testing.T) {
	_, srv := newOutcomeOrigin(t)
	clk := newFakeClock()
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	cb.now = clk.now
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb))
	fail503(t, c, srv.URL+"/bad")
	clk.advance(31 * time.Second)
	wantXCache(t, c, srv.URL+"/proxyhit", "proxy", "HIT")
	require.Equal(t, CircuitClosed, cb.State(srv.URL),
		"circuit, want closed: without a client cache, a proxy's X-Cache: HIT is a real answer")
}

type outcome struct {
	status int
	err    error
}

type outcomeOrigin struct {
	fail, hang atomic.Bool
	hits       atomic.Int32
	swrHits    atomic.Int32
	swrSeen    chan struct{}
	swrOnce    sync.Once
}

type recordingBreaker struct {
	mu  sync.Mutex
	got []outcome
}

func (b *recordingBreaker) Allow(*http.Request) (func(*http.Response, error), error) {
	return func(resp *http.Response, err error) {
		o := outcome{err: err}
		if resp != nil {
			o.status = resp.StatusCode
		}

		b.mu.Lock()
		b.got = append(b.got, o)
		b.mu.Unlock()
	}, nil
}

func (b *recordingBreaker) last(t *testing.T) outcome {
	t.Helper()

	got := b.outcomes()
	require.NotEmpty(t, got, "done was never called")

	return got[len(got)-1]
}

func (b *recordingBreaker) outcomes() []outcome {
	b.mu.Lock()
	defer b.mu.Unlock()

	return slices.Clone(b.got)
}

func fail503(t *testing.T, c *Client, url string) {
	t.Helper()

	_, err := c.Get(url)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr, "GET %s", url)
	require.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode, "GET %s: want a RetryError for a 503", url)
}

func newOutcomeOrigin(t *testing.T) (*outcomeOrigin, *httptest.Server) {
	t.Helper()

	o := &outcomeOrigin{swrSeen: make(chan struct{})}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.hits.Add(1)

		switch r.URL.Path {
		case "/cached":
			if o.hang.Load() {
				<-r.Context().Done()
				return
			}

			if o.fail.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}

			w.Header().Set("ETag", `"v1"`)

			if r.Header.Get("If-None-Match") == `"v1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}

			_, _ = w.Write([]byte("cached"))
		case "/fresh":
			w.Header().Set("Cache-Control", "max-age=3600")
			_, _ = w.Write([]byte("fresh"))
		case "/swr":
			if o.swrHits.Add(1) == 2 {
				o.swrOnce.Do(func() { close(o.swrSeen) })
			}

			w.Header().Set("Cache-Control", "max-age=0")
			w.Header().Set("ETag", `"s1"`)

			if r.Header.Get("If-None-Match") == `"s1"` {
				w.WriteHeader(http.StatusNotModified)
				return
			}

			_, _ = w.Write([]byte("swr"))
		case "/redirect":
			http.Redirect(w, r, "/fresh", http.StatusFound)
		case "/proxyhit":
			w.Header().Set(HeaderXCache, "HIT")
			_, _ = w.Write([]byte("proxy"))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)

	return o, srv
}

func wantXCache(t *testing.T, c *Client, url, body, xcache string) {
	t.Helper()
	gotBody, gotX := getAs(t, c, url)
	require.Equal(t, body, gotBody, "GET %s body", url)
	require.Equal(t, xcache, gotX, "GET %s X-Cache", url)
}
