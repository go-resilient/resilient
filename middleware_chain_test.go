package resilient

import (
	"context"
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

func TestMiddlewareStandardClientStillSeesRedirects(t *testing.T) {
	testCases := []struct {
		name     string
		getFirst bool
	}{
		{name: "Get first", getFirst: true},
		{name: "StandardClient first", getFirst: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := hopServer(t)

			var rec pathRecorder

			c := fastClient(WithMiddleware(rec.middleware))

			var redirects atomic.Int32

			std := c.StandardClient()
			std.CheckRedirect = func(*http.Request, []*http.Request) error {
				redirects.Add(1)
				return nil
			}
			viaGet := func() {
				resp, err := c.Get(srv.URL + "/start")
				require.NoError(t, err)
				body := readAndClose(t, resp)
				require.Equal(t, http.StatusOK, resp.StatusCode, "Get: Do follows redirects beneath the chain")
				require.Equal(t, "ok", body, "Get: Do follows redirects beneath the chain")
				assert.Equal(t, []string{"/start"}, rec.take(), "Get: middleware paths")
			}
			viaStd := func() {
				resp, err := std.Get(srv.URL + "/start")
				require.NoError(t, err)
				body := readAndClose(t, resp)
				require.Equal(t, http.StatusOK, resp.StatusCode, "StandardClient")
				require.Equal(t, "ok", body, "StandardClient")
				assert.Equal(t, []string{"/start", "/end"}, rec.take(),
					"StandardClient: middleware paths, want one RoundTrip per hop")
				assert.Equal(t, int32(1), redirects.Load(),
					"StandardClient's CheckRedirect runs: the redirect was followed inside the chain")
			}

			if tc.getFirst {
				viaGet()
				viaStd()
			} else {
				viaStd()
				viaGet()
			}
		})
	}
}

func TestMiddlewareBearerRefreshThroughStandardClientKeepsRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/end":
			_, _ = io.WriteString(w, "ok")
		case r.Header.Get("Authorization") == "Bearer fresh":
			http.Redirect(w, r, "/end", http.StatusFound)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	t.Cleanup(srv.Close)

	src := &scriptedSource{tokens: []string{"stale", "fresh"}}
	c := fastClient(WithMiddleware(BearerAuth(src)))
	warm, err := c.Get(srv.URL + "/end")
	require.NoError(t, err)
	readAndClose(t, warm)

	var redirects atomic.Int32

	std := c.StandardClient()
	std.CheckRedirect = func(*http.Request, []*http.Request) error {
		redirects.Add(1)
		return nil
	}
	resp, err := std.Get(srv.URL + "/start")
	require.NoError(t, err)
	body := readAndClose(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "ok", body)
	assert.Equal(t, int32(1), redirects.Load(),
		"CheckRedirect runs: BearerAuth's re-send after a 401 must reach the StandardClient's no-redirect client")
}

func TestMiddlewareRebuiltWhenFieldReplaced(t *testing.T) {
	srv, _ := hitCounter(t)

	var (
		mu  sync.Mutex
		log []string
	)

	c := fastClient(WithMiddleware(recording("a", &mu, &log)))
	step := func(name string, want ...string) {
		t.Helper()

		resp, err := c.Get(srv.URL)
		require.NoError(t, err, name)
		readAndClose(t, resp)
		mu.Lock()
		got := log
		log = nil
		mu.Unlock()
		assert.Equal(t, want, got, name)
	}
	step("initial", "a>", "<a")

	c.Middleware = []Middleware{recording("b", &mu, &log)}

	step("assigned a new slice", "b>", "<b")

	c.Middleware = append(c.Middleware, recording("c", &mu, &log))

	step("appended", "b>", "c>", "<c", "<b")

	c.Middleware = c.Middleware[:1]

	step("shortened", "b>", "<b")

	c.Middleware = nil

	step("cleared")
}

func TestMiddlewareContextReplacedFallsBack(t *testing.T) {
	srv := echoServer(t)

	var transportTrips atomic.Int32

	hc := &http.Client{Transport: RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		transportTrips.Add(1)
		return http.DefaultTransport.RoundTrip(req)
	})}
	detach := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			return next.RoundTrip(req.WithContext(context.Background()))
		})
	}
	c := fastClient(WithHTTPClient(hc), WithMiddleware(detach))

	testCases := []struct {
		name string
		get  func(string) (*http.Response, error)
	}{
		{name: "Get", get: c.Get},
		{name: "StandardClient", get: c.StandardClient().Get},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			transportTrips.Store(0)

			resp, err := tc.get(srv.URL)
			require.NoError(t, err)
			readAndClose(t, resp)
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, int32(1), transportTrips.Load(), "HTTPClient's transport runs")
		})
	}
}

func TestMiddlewareConstructorPanicDoesNotWedgeClient(t *testing.T) {
	srv, _ := hitCounter(t)

	var ctors atomic.Int32

	flaky := func(next http.RoundTripper) http.RoundTripper {
		if ctors.Add(1) == 1 {
			panic("constructor failed")
		}

		return next
	}
	c := fastClient(WithMiddleware(flaky))

	assert.Panics(t, func() { _, _ = c.Get(srv.URL) }, "first Get did not panic")

	done := make(chan error, 1)

	go func() {
		resp, err := c.Get(srv.URL)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}

		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err, "second Get")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "second Get blocked after a constructor panicked: the chain lock was not released")
	}

	assert.Equal(t, int32(2), ctors.Load(), "constructor runs (the panicked build is retried)")
}

func TestMiddlewareConstructedOncePerClient(t *testing.T) {
	srv, _ := failThenOK(t, 2, http.StatusServiceUnavailable)

	var ctors, trips atomic.Int32

	c := fastClient(WithMiddleware(countingMiddleware(&ctors, &trips)))
	for range 2 {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err)
		readAndClose(t, resp)
	}

	assert.Equal(t, int32(4), trips.Load(), "middleware RoundTrip runs (once per attempt)")
	assert.Equal(t, int32(1), ctors.Load(), "middleware constructor runs for 4 attempts (once per Client)")
}

func TestMiddlewareConstructedOnceConcurrently(t *testing.T) {
	srv, _ := hitCounter(t)

	var ctors, trips atomic.Int32

	c := fastClient(WithMiddleware(countingMiddleware(&ctors, &trips)))

	const n = 20

	start := make(chan struct{})
	errs := make(chan error, n)

	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()

			<-start

			resp, err := c.Get(srv.URL)
			if err != nil {
				errs <- err
				return
			}

			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		assert.NoError(t, err)
	}

	assert.Equal(t, int32(n), trips.Load(), "middleware RoundTrip runs")
	assert.Equal(t, int32(1), ctors.Load(), "middleware constructor runs for concurrent requests on a new Client")
}

func TestMiddlewareStateSharedWithStandardClient(t *testing.T) {
	srv, _ := hitCounter(t)

	var ctors atomic.Int32

	c := fastClient(WithRetryMax(0), WithMiddleware(quotaMiddleware(3, &ctors)))

	std := c.StandardClient()
	for i, get := range []func(string) (*http.Response, error){c.Get, std.Get, c.Get} {
		resp, err := get(srv.URL)
		require.NoError(t, err, "request %d within the quota", i+1)
		readAndClose(t, resp)
	}

	testCases := []struct {
		name string
		get  func(string) (*http.Response, error)
	}{
		{name: "Get", get: c.Get},
		{name: "StandardClient", get: c.StandardClient().Get},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := tc.get(srv.URL)
			if err == nil {
				readAndClose(t, resp)
			}

			assert.ErrorIs(t, err, errQuotaUsed,
				"request past the quota must fail; the middleware's state must outlive one attempt")
		})
	}

	assert.Equal(t, int32(1), ctors.Load(), "middleware constructor runs for Get and StandardClient together")
}

func TestMiddlewareStatePerClient(t *testing.T) {
	srv, _ := hitCounter(t)

	var ctors atomic.Int32

	mw := quotaMiddleware(1, &ctors)
	c1 := fastClient(WithRetryMax(0), WithMiddleware(mw))

	c2 := fastClient(WithRetryMax(0), WithMiddleware(mw))
	for i, c := range []*Client{c1, c2} {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err, "client %d, first request (clients must not share middleware state)", i+1)
		readAndClose(t, resp)
	}

	resp, err := c1.Get(srv.URL)
	if err == nil {
		readAndClose(t, resp)
	}

	assert.ErrorIs(t, err, errQuotaUsed, "client 1, second request must fail past its quota of 1")
	assert.Equal(t, int32(2), ctors.Load(), "middleware constructor runs for two Clients")
}

func TestMiddlewareZeroValueClient(t *testing.T) {
	srv, _ := hitCounter(t)

	var ctors, trips atomic.Int32

	c := &Client{Middleware: []Middleware{countingMiddleware(&ctors, &trips)}}
	for range 3 {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err)
		readAndClose(t, resp)
	}

	assert.Equal(t, int32(1), ctors.Load(), "zero-value Client: constructor runs")
	assert.Equal(t, int32(3), trips.Load(), "zero-value Client: RoundTrip runs")
}

type pathRecorder struct {
	mu    sync.Mutex
	paths []string
}

func (p *pathRecorder) middleware(next http.RoundTripper) http.RoundTripper {
	return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		p.mu.Lock()
		p.paths = append(p.paths, req.URL.Path)
		p.mu.Unlock()

		return next.RoundTrip(req)
	})
}

func (p *pathRecorder) take() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := p.paths
	p.paths = nil

	return out
}

func countingMiddleware(ctors, trips *atomic.Int32) Middleware {
	return func(next http.RoundTripper) http.RoundTripper {
		ctors.Add(1)

		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			trips.Add(1)
			return next.RoundTrip(req)
		})
	}
}

func hopServer(t *testing.T) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/end", http.StatusFound)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv
}

func quotaMiddleware(limit int32, ctors *atomic.Int32) Middleware {
	return func(next http.RoundTripper) http.RoundTripper {
		ctors.Add(1)

		var used atomic.Int32

		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if used.Add(1) > limit {
				closeBody(req)
				return nil, errQuotaUsed
			}

			return next.RoundTrip(req)
		})
	}
}
