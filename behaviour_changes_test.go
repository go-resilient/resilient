package resilient

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryAfter5xxUsesNewConnection(t *testing.T) {
	url, conns := statusSeqServer(t, 503, 503)
	c := fastClient(WithRetryMax(2))
	getOK(t, c.Get, url)
	atLeastNewConns(t, 3, conns, "connections: each retry after a 503 needs a new one")
}

func TestRetryAfter5xxUsesNewConnectionWithCoalescing(t *testing.T) {
	for name, server := range map[string]func(*testing.T, ...int) (string, *atomic.Int32){
		"shared body": statusSeqServer,
		"owned body":  chunkedSeqServer,
	} {
		t.Run(name, func(t *testing.T) {
			url, conns := server(t, 503, 503)
			c := fastClient(WithRetryMax(2), WithETagCache(NewMemoryCache(10), WithCoalescing()))
			getOK(t, c.Get, url)
			atLeastNewConns(t, 3, conns, "connections: each retry after a 503 needs a new one")
		})
	}
}

func TestCloseUnreadKeepsConnection(t *testing.T) {
	for name, tc := range map[string]struct {
		server func(*testing.T, ...int) (string, *atomic.Int32)
		opts   []CacheOption
	}{
		"no coalescing":           {server: statusSeqServer},
		"coalescing, shared body": {server: statusSeqServer, opts: []CacheOption{WithCoalescing()}},
		"coalescing, owned body":  {server: chunkedSeqServer, opts: []CacheOption{WithCoalescing()}},
	} {
		t.Run(name, func(t *testing.T) {
			url, conns := tc.server(t)

			c := fastClient(WithETagCache(NewMemoryCache(10), tc.opts...))
			for range 30 {
				resp, err := c.Get(url)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, resp.StatusCode)
				resp.Body.Close()
				time.Sleep(2 * time.Millisecond)
			}

			assert.LessOrEqual(t, conns.Load(), int32(3), "connections for 30 GETs closed unread")
		})
	}
}

func TestCoalescedReaderSurvivesOtherCancel(t *testing.T) {
	big := strings.Repeat("y", 64<<10)
	release := make(chan struct{})

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(50 * time.Millisecond)
		w.Header().Set("Content-Length", strconv.Itoa(len(big)+4))
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "head")
		w.(http.Flusher).Flush()
		<-release

		_, _ = io.WriteString(w, big)
	}))
	t.Cleanup(srv.Close)

	shared := &http.Client{Transport: NewCacheTransport(http.DefaultTransport.(*http.Transport).Clone(), NewMemoryCache(10), WithCoalescing())}
	pass := fastClient(WithRetryMax(0), WithHTTPClient(shared), WithErrorHandler(PassthroughErrorHandler))
	drop := fastClient(WithRetryMax(0), WithHTTPClient(shared))

	var (
		wg       sync.WaitGroup
		passBody []byte
		passErr  error
	)

	gotHeaders := make(chan struct{})

	wg.Go(func() {
		resp, err := pass.Get(srv.URL)

		close(gotHeaders)

		if err != nil {
			passErr = err
			return
		}

		<-release

		passBody, passErr = io.ReadAll(resp.Body)
		resp.Body.Close()
	})
	wg.Go(func() {
		_, err := drop.Get(srv.URL)
		assert.Error(t, err)
	})
	<-gotHeaders
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	require.NoError(t, passErr)
	assert.Len(t, passBody, len(big)+4, "body the other reader got")
	assert.Equal(t, int32(1), hits.Load(), "origin hits")
}

func TestRetryAfter429ReusesConnection(t *testing.T) {
	url, conns := statusSeqServer(t, 429, 429)
	c := fastClient(WithRetryMax(2))
	getOK(t, c.Get, url)
	assert.Equal(t, int32(1), conns.Load(), "connections: a 429 says nothing about the connection")
}

func TestExhaustedRetriesDropFailingConnections(t *testing.T) {
	other, otherConns := connServer(t)
	bad, badConns := connServer(t)
	c := fastClient(WithRetryMax(1))
	getOK(t, c.Get, other)
	fail503(t, c, bad+"/503")
	getOK(t, c.Get, bad)
	getOK(t, c.Get, other)
	atLeastNewConns(t, 3, badConns, "connections to the failing host: neither 503's is reused")
	assert.Equal(t, int32(1), otherConns.Load(), "connections to the healthy host: the warm one is reused")
}

func TestPassthroughErrorHandler5xxConnectionIsCallers(t *testing.T) {
	url, conns := statusSeqServer(t, 503)
	c := fastClient(WithRetryMax(0), WithErrorHandler(PassthroughErrorHandler))
	resp, err := c.Get(url)
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	getOK(t, c.Get, url)
	assert.Equal(t, int32(1), conns.Load(), "connections")
}

func TestSlowCallThresholdOffIgnoresCallerDeadlines(t *testing.T) {
	srv, _ := hangingServer(t)
	cb := NewCircuitBreaker(WithFailureThreshold(2))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb))
	for range 3 {
		_ = getWithDeadline(t, c, srv.URL, 60*time.Millisecond)
	}

	assert.Equal(t, CircuitClosed, cb.State(srv.URL), "circuit without a slow-call threshold")
}

func TestSlowCallThresholdOpensOnHangingServer(t *testing.T) {
	for name, opts := range map[string][]Option{
		"no cache":   nil,
		"ETag cache": {WithETagCache(NewMemoryCache(10))},
		"Timeout":    {WithTimeout(time.Minute)},
	} {
		t.Run(name, func(t *testing.T) {
			srv, hits := hangingServer(t)
			cb := NewCircuitBreaker(WithFailureThreshold(2), WithSlowCallThreshold(20*time.Millisecond))

			c := fastClient(append([]Option{WithRetryMax(0), WithCircuitBreaker(cb)}, opts...)...)
			for range 2 {
				_ = getWithDeadline(t, c, srv.URL, 80*time.Millisecond)
			}

			require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit after 2 slow calls the caller's deadline cut off")

			before := hits.Load()
			err := getWithDeadline(t, c, srv.URL, 80*time.Millisecond)
			assert.ErrorIs(t, err, ErrCircuitOpen)
			assert.Equal(t, before, hits.Load(), "requests sent while open")
		})
	}
}

func TestSlowCallThresholdIgnoresConnectionWait(t *testing.T) {
	hold := make(chan struct{})

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		if r.URL.Path == "/stream" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-hold

			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(hold) })

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxConnsPerHost = 1
	t.Cleanup(tr.CloseIdleConnections)

	cb := NewCircuitBreaker(WithFailureThreshold(2), WithSlowCallThreshold(30*time.Millisecond))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithHTTPClient(&http.Client{Transport: tr}),
		WithTimeout(0), WithAttemptTimeout(0))
	resp, err := c.Get(srv.URL + "/stream")
	require.NoError(t, err)

	defer resp.Body.Close()

	for range 3 {
		err := getWithDeadline(t, c, srv.URL+"/fast", 80*time.Millisecond)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}

	assert.Equal(t, int32(1), hits.Load(), "requests that reached the server")
	assert.Equal(t, CircuitClosed, cb.State(srv.URL), "circuit: no request was written")
}

func TestSlowCallThresholdIgnoresShortDeadlines(t *testing.T) {
	srv, _ := hangingServer(t)
	cb := NewCircuitBreaker(WithFailureThreshold(2), WithSlowCallThreshold(300*time.Millisecond))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb))
	for range 3 {
		_ = getWithDeadline(t, c, srv.URL, 40*time.Millisecond)
	}

	assert.Equal(t, CircuitClosed, cb.State(srv.URL), "circuit: the deadline was shorter than the threshold")
}

func TestSlowCallThresholdIgnoresCancellation(t *testing.T) {
	srv, _ := hangingServer(t)
	cb := NewCircuitBreaker(WithFailureThreshold(2), WithSlowCallThreshold(20*time.Millisecond))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb))

	for range 3 {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(80*time.Millisecond, cancel)

		req, err := NewRequest(http.MethodGet, srv.URL, nil)
		require.NoError(t, err)
		_, err = c.DoRequest(req.WithContext(ctx))
		require.ErrorIs(t, err, context.Canceled)
		cancel()
	}

	assert.Equal(t, CircuitClosed, cb.State(srv.URL), "circuit: the caller cancelled")
}

func TestSlowCallThresholdExcludesLimiterWait(t *testing.T) {
	srv, hits := hangingServer(t)
	cb := NewCircuitBreaker(WithFailureThreshold(2), WithSlowCallThreshold(150*time.Millisecond))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithRateLimiter(slowLimiter{d: 150 * time.Millisecond}))
	for range 3 {
		_ = getWithDeadline(t, c, srv.URL, 250*time.Millisecond)
	}

	require.Equal(t, int32(3), hits.Load(), "requests sent")
	assert.Equal(t, CircuitClosed, cb.State(srv.URL),
		"circuit: each call was in flight about 100ms, under the threshold, after waiting 150ms on the limiter")
}

func TestSlowCallThresholdNeedsNoResponseAndTiming(t *testing.T) {
	const host = "http://h.test"

	slowAttempt := func(timed bool) *http.Request {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
		t.Cleanup(cancel)

		if timed {
			rep := &attemptReport{}
			rep.wrote()
			rep.wroteAt = rep.wroteAt.Add(-time.Second)
			rep.ended()
			ctx = withAttemptReport(ctx, rep)
		}

		return httptest.NewRequest(http.MethodGet, host, nil).WithContext(ctx)
	}
	for name, tc := range map[string]struct {
		timed bool
		resp  *http.Response
		want  CircuitState
	}{
		"no response":                     {timed: true, want: CircuitOpen},
		"headers arrived":                 {timed: true, resp: &http.Response{StatusCode: http.StatusServiceUnavailable}, want: CircuitClosed},
		"no timing (not sent through Do)": {timed: false, want: CircuitClosed},
	} {
		t.Run(name, func(t *testing.T) {
			cb := NewCircuitBreaker(WithFailureThreshold(1), WithSlowCallThreshold(500*time.Millisecond))
			done, err := cb.Allow(slowAttempt(tc.timed))
			require.NoError(t, err)
			done(tc.resp, context.DeadlineExceeded)
			assert.Equal(t, tc.want, cb.State(host))
		})
	}
}

func TestOpenCircuitServesFreshEntry(t *testing.T) {
	o := newOfflineOrigin(t)
	c, cb, log := openCircuitClient(t, o, []CacheOption{WithFreshness()}, "/fresh")
	hits, transitions := o.hits.Load(), log.count()
	resp, err := c.Get(o.srv.URL + "/fresh")
	require.NoError(t, err)

	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, "/fresh", string(body))
	assert.Equal(t, "HIT", resp.Header.Get("X-Cache"))
	assert.True(t, FromCache(resp), "FromCache")
	assert.False(t, IsStale(resp), "IsStale")
	assert.Equal(t, hits, o.hits.Load(), "origin hits")
	assert.Equal(t, CircuitOpen, cb.State(o.srv.URL), "circuit")
	assert.Equal(t, transitions, log.count(), "state changes")

	_, err = c.Get(o.srv.URL + "/uncached")
	assert.ErrorIs(t, err, ErrCircuitOpen, "a request the cache can't answer")
}

func TestOpenCircuitServesStaleIfError(t *testing.T) {
	o := newOfflineOrigin(t)
	c, cb, log := openCircuitClient(t, o, []CacheOption{WithStaleIfError(time.Hour)}, "/stale")
	hits, transitions := o.hits.Load(), log.count()
	wantXCache(t, c, o.srv.URL+"/stale", "/stale", "STALE")
	assert.Equal(t, hits, o.hits.Load(), "origin hits")
	assert.Equal(t, CircuitOpen, cb.State(o.srv.URL), "circuit")
	assert.Equal(t, transitions, log.count(), "state changes")
}

func TestOpenCircuitRefusesUnservableEntries(t *testing.T) {
	for name, tc := range map[string]struct {
		path string
		opts []CacheOption
		hdr  http.Header
	}{
		"outside the stale-if-error window": {path: "/old", opts: []CacheOption{WithStaleIfError(time.Hour)}},
		"must-revalidate":                   {path: "/must", opts: []CacheOption{WithStaleIfError(time.Hour)}},
		"stale without stale-if-error":      {path: "/stale", opts: []CacheOption{WithFreshness()}},
		"fresh without WithFreshness":       {path: "/fresh"},
		"request no-cache":                  {path: "/fresh", opts: []CacheOption{WithFreshness(), WithStaleIfError(time.Hour)}, hdr: http.Header{"Cache-Control": {"no-cache"}}},
		"request min-fresh":                 {path: "/fresh", opts: []CacheOption{WithFreshness()}, hdr: http.Header{"Cache-Control": {"min-fresh=7200"}}},
		"unsatisfiable range":               {path: "/fresh", opts: []CacheOption{WithFreshness()}, hdr: http.Header{"Range": {"bytes=100-"}}},
	} {
		t.Run(name, func(t *testing.T) {
			o := newOfflineOrigin(t)

			if tc.path == "/fresh" && len(tc.opts) == 0 {
				tc.path = "/stale"
			}

			c, _, _ := openCircuitClient(t, o, tc.opts, tc.path)
			hits := o.hits.Load()
			req, err := NewRequest(http.MethodGet, o.srv.URL+tc.path, nil)
			require.NoError(t, err)

			for k, v := range tc.hdr {
				req.Header[k] = v
			}

			_, err = c.DoRequest(req)
			assert.ErrorIs(t, err, ErrCircuitOpen)
			assert.Equal(t, hits, o.hits.Load(), "origin hits")
		})
	}
}

func TestOpenCircuitServesRange(t *testing.T) {
	o := newOfflineOrigin(t)
	c, _, _ := openCircuitClient(t, o, []CacheOption{WithFreshness()}, "/fresh")
	req, err := NewRequest(http.MethodGet, o.srv.URL+"/fresh", nil)
	require.NoError(t, err)
	req.Header.Set("Range", "bytes=1-3")
	resp, err := c.DoRequest(req)
	require.NoError(t, err)

	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, http.StatusPartialContent, resp.StatusCode)
	assert.Equal(t, "fre", string(body))
}

func TestRateLimiterRefusalServesFreshEntry(t *testing.T) {
	o := newOfflineOrigin(t)
	hl := NewHeaderRateLimiter(WithMaxWait(0))
	cb := NewCircuitBreaker()
	c := fastClient(WithRetryMax(0), WithRateLimiter(hl), WithCircuitBreaker(cb),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, o.srv.URL+"/quota", "/quota", "")
	host := hostKey(mustParseURL(t, o.srv.URL))
	quota := func() (int64, int64) {
		hl.mu.Lock()
		defer hl.mu.Unlock()

		h := hl.hosts[host]
		require.NotNil(t, h, "host state")
		require.Len(t, h.windows, 1)

		return h.windows[0].remaining, h.inFlight
	}
	remaining, inFlight := quota()
	require.Equal(t, int64(0), remaining, "remaining after the server reported none")

	_, err := c.Get(o.srv.URL + "/uncached")
	require.ErrorIs(t, err, ErrRateLimited, "a request the cache can't answer")

	wantXCache(t, c, o.srv.URL+"/quota", "/quota", "HIT")
	assert.Equal(t, int32(1), o.hits.Load(), "origin hits")

	r, f := quota()
	assert.Equal(t, remaining, r, "remaining: no unit spent")
	assert.Equal(t, inFlight, f, "in flight")
	assert.Equal(t, CircuitClosed, cb.State(o.srv.URL), "circuit")
}

func TestOfflineLookupUsesMiddlewareIdentity(t *testing.T) {
	o := newOfflineOrigin(t)

	var identity atomic.Value
	identity.Store("alice")

	auth := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			r := req.Clone(req.Context())
			r.Header.Set("Authorization", "Bearer "+identity.Load().(string))

			return next.RoundTrip(r)
		})
	}
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithMiddleware(auth),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, o.srv.URL+"/private", "Bearer alice", "")
	fail503(t, c, o.srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(o.srv.URL))

	wantXCache(t, c, o.srv.URL+"/private", "Bearer alice", "HIT")
	identity.Store("bob")

	_, err := c.Get(o.srv.URL + "/private")
	assert.ErrorIs(t, err, ErrCircuitOpen, "another identity's entry")
}

func TestOfflineLookupSurvivesContextReplacingMiddleware(t *testing.T) {
	o := newOfflineOrigin(t)
	detach := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			resp, err := next.RoundTrip(req.WithContext(ctx))
			if err != nil {
				return nil, err
			}

			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(body))

			return resp, err
		})
	}
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithMiddleware(detach),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "")
	fail503(t, c, o.srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(o.srv.URL))
	hits := o.hits.Load()

	_, err := c.Get(o.srv.URL + "/uncached")
	assert.ErrorIs(t, err, ErrCircuitOpen, "a request the cache can't answer")
	assert.Equal(t, hits, o.hits.Load(), "origin hits while open")
	wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "HIT")
	assert.Equal(t, hits, o.hits.Load(), "origin hits while open")
}

func TestOfflineLookupSendsJarCookies(t *testing.T) {
	o := newOfflineOrigin(t)
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	jar.SetCookies(mustParseURL(t, o.srv.URL), []*http.Cookie{{Name: "sid", Value: "1"}})

	cb := NewCircuitBreaker(WithFailureThreshold(1))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithHTTPClient(&http.Client{Jar: jar}),
		WithETagCache(NewMemoryCache(100), WithFreshness()))
	wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "")
	wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "HIT")
	fail503(t, c, o.srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(o.srv.URL))
	hits := o.hits.Load()
	wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "HIT")
	assert.Equal(t, hits, o.hits.Load(), "origin hits while open")
}

func TestOfflineLookupNeverReachesTheNetwork(t *testing.T) {
	o := newOfflineOrigin(t)
	below := &countingTransport{next: http.DefaultTransport.(*http.Transport).Clone()}
	cb := NewCircuitBreaker(WithFailureThreshold(1))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithHTTPClient(&http.Client{Transport: below}),
		WithETagCache(NewMemoryCache(100), WithFreshness(), WithStaleIfError(time.Hour), WithCoalescing()))
	for _, p := range []string{"/fresh", "/stale", "/must"} {
		wantXCache(t, c, o.srv.URL+p, p, "")
	}

	fail503(t, c, o.srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(o.srv.URL))

	sent := below.n.Load()

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			wantXCache(t, c, o.srv.URL+"/fresh", "/fresh", "HIT")
			wantXCache(t, c, o.srv.URL+"/stale", "/stale", "STALE")
			_, err := c.Get(o.srv.URL + "/must")
			assert.ErrorIs(t, err, ErrCircuitOpen)
			_, err = c.Get(o.srv.URL + "/uncached")
			assert.ErrorIs(t, err, ErrCircuitOpen)
		})
	}

	wg.Wait()
	assert.Equal(t, sent, below.n.Load(), "requests that reached the transport beneath the cache")
}

func TestOfflineAnswerThroughEveryEntryPoint(t *testing.T) {
	o := newOfflineOrigin(t)
	c, _, _ := openCircuitClient(t, o, []CacheOption{WithFreshness()}, "/fresh")
	url := o.srv.URL + "/fresh"

	std := c.StandardClient()
	resp, err := std.Get(url)
	require.NoError(t, err, "StandardClient")

	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, "/fresh", string(body), "StandardClient")
	assert.Equal(t, "HIT", resp.Header.Get("X-Cache"), "StandardClient")

	rt := &http.Client{Transport: &RoundTripper{Client: c}}
	resp, err = rt.Get(url)
	require.NoError(t, err, "RoundTripper")
	resp.Body.Close()
	assert.Equal(t, "HIT", resp.Header.Get("X-Cache"), "RoundTripper")

	var out any

	req, err := NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err = c.DoJSON(req, &out)
	require.NotNil(t, resp, "DoJSON: %v", err)
	assert.NotErrorIs(t, err, ErrCircuitOpen, "DoJSON")
	assert.Equal(t, "HIT", resp.Header.Get("X-Cache"), "DoJSON")
}

func TestRefusalWithoutCacheUnchanged(t *testing.T) {
	o := newOfflineOrigin(t)
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb))
	getOK200 := func(path string) {
		resp, err := c.Get(o.srv.URL + path)
		require.NoError(t, err)
		resp.Body.Close()
	}
	getOK200("/fresh")
	fail503(t, c, o.srv.URL+"/bad")
	hits := o.hits.Load()
	_, err := c.Get(o.srv.URL + "/fresh")
	assert.ErrorIs(t, err, ErrCircuitOpen)
	assert.Equal(t, hits, o.hits.Load(), "origin hits")
}

func statusSeqServer(t *testing.T, seq ...int) (string, *atomic.Int32) {
	t.Helper()

	var (
		conns atomic.Int32
		mu    sync.Mutex
	)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		code := http.StatusOK
		if len(seq) > 0 {
			code, seq = seq[0], seq[1:]
		}
		mu.Unlock()
		w.WriteHeader(code)
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv.URL, &conns
}

func atLeastNewConns(t *testing.T, want int32, conns *atomic.Int32, msg string) {
	t.Helper()
	assert.GreaterOrEqual(t, conns.Load(), want-1, "%s (want %d, allowing one rare reuse)", msg, want)
}

func chunkedSeqServer(t *testing.T, seq ...int) (string, *atomic.Int32) {
	t.Helper()

	var (
		conns atomic.Int32
		mu    sync.Mutex
	)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		code := http.StatusOK
		if len(seq) > 0 {
			code, seq = seq[0], seq[1:]
		}
		mu.Unlock()
		w.WriteHeader(code)
		w.(http.Flusher).Flush()
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv.URL, &conns
}

func hangingServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}

func getWithDeadline(t *testing.T, c *Client, url string, d time.Duration) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()

	req, err := NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)

	resp, err := c.DoRequest(req.WithContext(ctx))
	if resp != nil {
		resp.Body.Close()
	}

	require.Error(t, err)

	return err
}

type slowLimiter struct{ d time.Duration }

func (l slowLimiter) Wait(ctx context.Context, _ *http.Request) error { return sleepContext(ctx, l.d) }

func (slowLimiter) Update(*http.Request, *http.Response) {}

type offlineOrigin struct {
	hits atomic.Int32
	srv  *httptest.Server
}

func newOfflineOrigin(t *testing.T) *offlineOrigin {
	t.Helper()

	o := &offlineOrigin{}
	o.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.hits.Add(1)

		h := w.Header()

		switch r.URL.Path {
		case "/fresh":
			h.Set("Cache-Control", "max-age=3600")
		case "/stale":
			h.Set("ETag", `"s"`)
			h.Set("Cache-Control", "max-age=0")
		case "/old":
			h.Set("ETag", `"o"`)
			h.Set("Cache-Control", "max-age=60")
			h.Set("Date", time.Now().Add(-2*time.Hour).UTC().Format(http.TimeFormat))
		case "/must":
			h.Set("ETag", `"m"`)
			h.Set("Cache-Control", "max-age=0, must-revalidate")
		case "/quota":
			h.Set("Cache-Control", "max-age=3600")
			h.Set("RateLimit-Remaining", "0")
			h.Set("RateLimit-Reset", "60")
		case "/private":
			h.Set("Cache-Control", "max-age=3600")

			_, _ = io.WriteString(w, r.Header.Get("Authorization"))

			return
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}

		_, _ = io.WriteString(w, r.URL.Path)
	}))
	t.Cleanup(o.srv.Close)

	return o
}

type transitionLog struct {
	mu sync.Mutex
	n  int
}

func (l *transitionLog) hook(string, CircuitState, CircuitState) {
	l.mu.Lock()
	l.n++
	l.mu.Unlock()
}

func (l *transitionLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.n
}

func openCircuitClient(t *testing.T, o *offlineOrigin, cacheOpts []CacheOption, paths ...string) (*Client, *HostCircuitBreaker, *transitionLog) {
	t.Helper()

	log := &transitionLog{}
	cb := NewCircuitBreaker(WithFailureThreshold(1), WithStateChangeHook(log.hook))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithETagCache(NewMemoryCache(100), cacheOpts...))
	for _, p := range paths {
		wantXCache(t, c, o.srv.URL+p, p, "")
	}

	fail503(t, c, o.srv.URL+"/bad")
	require.Equal(t, CircuitOpen, cb.State(o.srv.URL), "circuit")

	return c, cb, log
}

type countingTransport struct {
	next http.RoundTripper
	n    atomic.Int32
}

func (t *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.n.Add(1)
	return t.next.RoundTrip(req)
}
