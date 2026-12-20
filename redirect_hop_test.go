package resilient

import (
	"context"
	"io"
	"net"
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

func TestStandardClientRedirectDropsSensitiveDefaults(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
	})
	c := m.client(WithHeader("Authorization", "Basic x"), WithHeader("Cookie", "s=1"),
		WithHeader("Proxy-Authorization", "Basic p"), WithHeader("X-Trace", "1"))
	fetch(t, c.StandardClient().Get, "http://a.test/start")

	hops := m.take()
	wantTrail(t, hops, "Authorization", "a.test/start Authorization=Basic x", "b.test/obj Authorization=")
	wantTrail(t, hops, "Cookie", "a.test/start Cookie=s=1", "b.test/obj Cookie=")
	wantTrail(t, hops, "Proxy-Authorization", "a.test/start Proxy-Authorization=Basic p", "b.test/obj Proxy-Authorization=")
	wantTrail(t, hops, "X-Trace", "a.test/start X-Trace=1", "b.test/obj X-Trace=1")
}

func TestStandardClientRedirectKeepsDefaultsSameDomain(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/x":   redirectTo("http://a.test/y", http.StatusMovedPermanently),
		"a.test/sub": redirectTo("http://api.a.test/obj", http.StatusFound),
	})
	std := m.client(WithHeader("Authorization", "Basic x"), WithHeader("Cookie", "s=1")).StandardClient()
	fetch(t, std.Get, "http://a.test/x")
	fetch(t, std.Get, "http://a.test/sub")

	hops := m.take()
	wantTrail(t, hops, "Authorization",
		"a.test/x Authorization=Basic x", "a.test/y Authorization=Basic x",
		"a.test/sub Authorization=Basic x", "api.a.test/obj Authorization=Basic x")
	wantTrail(t, hops, "Cookie",
		"a.test/x Cookie=s=1", "a.test/y Cookie=s=1",
		"a.test/sub Cookie=s=1", "api.a.test/obj Cookie=s=1")
}

func TestStandardClientRedirectDropsBearerCrossDomain(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
	})
	fetch(t, bearerClient(m, tokSource()).StandardClient().Get, "http://a.test/start")
	wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Bearer tok", "b.test/obj Authorization=")
}

func TestStandardClientRedirectStripIsSticky(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/hop", http.StatusFound),
		"b.test/hop":   redirectTo("http://a.test/back", http.StatusFound),
	})
	c := bearerClient(m, tokSource(), WithHeader("Cookie", "s=1"))
	fetch(t, c.StandardClient().Get, "http://a.test/start")

	hops := m.take()
	wantTrail(t, hops, "Authorization",
		"a.test/start Authorization=Bearer tok", "b.test/hop Authorization=", "a.test/back Authorization=")
	wantTrail(t, hops, "Cookie", "a.test/start Cookie=s=1", "b.test/hop Cookie=", "a.test/back Cookie=")
}

func TestStandardClientRedirectKeepsBearerSameDomain(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/x":    redirectTo("http://a.test/y", http.StatusMovedPermanently),
		"a.test/sub":  redirectTo("http://api.a.test/obj", http.StatusFound),
		"a.test/case": redirectTo("http://A.TEST/c", http.StatusFound),
	})

	std := bearerClient(m, tokSource()).StandardClient()
	for _, path := range []string{"/x", "/sub", "/case"} {
		fetch(t, std.Get, "http://a.test"+path)
	}

	wantTrail(t, m.take(), "Authorization",
		"a.test/x Authorization=Bearer tok", "a.test/y Authorization=Bearer tok",
		"a.test/sub Authorization=Bearer tok", "api.a.test/obj Authorization=Bearer tok",
		"a.test/case Authorization=Bearer tok", "a.test/c Authorization=Bearer tok")
}

func TestStandardClientRedirectSkipsMiddlewareCrossDomain(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
		"a.test/x":     redirectTo("http://a.test/y", http.StatusFound),
	})

	var calls atomic.Int32

	count := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			return next.RoundTrip(r)
		})
	}
	std := m.client(WithMiddleware(count)).StandardClient()
	fetch(t, std.Get, "http://a.test/start")
	assert.Equal(t, int32(1), calls.Swap(0), "middleware runs for a.test -> b.test")
	fetch(t, std.Get, "http://a.test/x")
	assert.Equal(t, int32(2), calls.Load(), "middleware runs for a.test/x -> a.test/y")
}

func TestStandardClientRedirectForeign401DoesNotRefreshToken(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
		"b.test/obj":   func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusUnauthorized) },
	})
	src := &scriptedSource{tokens: []string{"tok", "tok2"}}
	code := fetch(t, bearerClient(m, src).StandardClient().Get, "http://a.test/start")
	assert.Equal(t, http.StatusUnauthorized, code)
	assert.Equal(t, []string{""}, src.callsSoFar(), "Token calls (rejected arg): want one call for a.test only")
	wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Bearer tok", "b.test/obj Authorization=")
}

func TestStandardClientRedirectRetriesBareHop(t *testing.T) {
	var bHits atomic.Int32

	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
		"b.test/obj": func(w http.ResponseWriter, r *http.Request) {
			if bHits.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		},
	})
	code := fetch(t, bearerClient(m, tokSource()).StandardClient().Get, "http://a.test/start")
	assert.Equal(t, http.StatusOK, code, "want 200 after a retry")
	wantTrail(t, m.take(), "Authorization",
		"a.test/start Authorization=Bearer tok", "b.test/obj Authorization=", "b.test/obj Authorization=")
}

func TestStandardClientRedirectBaseURL(t *testing.T) {
	testCases := []struct {
		name                  string
		location              string
		expectedAuthorization string
	}{
		{name: "absolute same host", location: "http://a.test/v1/users/", expectedAuthorization: "Bearer tok"},
		{name: "relative same host", location: "/v1/users/", expectedAuthorization: "Bearer tok"},
		{name: "other domain", location: "http://b.test/v1/users/", expectedAuthorization: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{
				"a.test/v1/users": redirectTo(tc.location, http.StatusFound),
			})
			std := bearerClient(m, tokSource(), WithBaseURL("http://a.test/v1")).StandardClient()
			fetch(t, std.Get, "users")

			hops := m.take()
			require.Len(t, hops, 2, "server requests")
			assert.Equal(t, tc.expectedAuthorization, hops[1].Header.Get("Authorization"), "hop to %s", tc.location)
		})
	}
}

func TestStandardClientRedirectBareSurvivesDerivedRequests(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
		"a.test/post":  redirectTo("http://b.test/post", http.StatusTemporaryRedirect),
	})
	c := bearerClient(m, tokSource(), WithTimeout(5*time.Second), WithIdempotencyKeys(IdempotencyKeys{}))
	std := c.StandardClient()
	fetch(t, std.Get, "http://a.test/start")
	wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Bearer tok", "b.test/obj Authorization=")

	resp, err := std.Post("http://a.test/post", "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)

	hops := m.take()
	wantTrail(t, hops, "Authorization", "a.test/post Authorization=Bearer tok", "b.test/post Authorization=")

	if len(hops) == 2 {
		assert.NotEmpty(t, hops[1].Header.Get("Idempotency-Key"), "bare POST hop lost its idempotency key")
	}
}

func TestStandardClientRedirectCallerHeaderOnBareHop(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://b.test/obj", http.StatusFound),
	})
	std := bearerClient(m, tokSource()).StandardClient()
	std.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		req.Header.Set("Authorization", "Presigned p")
		return nil
	}
	fetch(t, std.Get, "http://a.test/start")
	wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Bearer tok", "b.test/obj Authorization=Presigned p")
}

func TestStandardClientRedirectParity(t *testing.T) {
	routes := map[string]http.HandlerFunc{
		"a.test/cross":  redirectTo("http://b.test/obj", http.StatusFound),
		"a.test/sticky": redirectTo("http://b.test/hop", http.StatusFound),
		"b.test/hop":    redirectTo("http://a.test/back", http.StatusFound),
		"a.test/x":      redirectTo("http://a.test/y", http.StatusFound),
		"a.test/sub":    redirectTo("http://api.a.test/obj", http.StatusFound),
	}
	bearerOptions := []Option{WithMiddleware(BearerAuth(tokSource())), WithHeader("X-Trace", "1")}
	defaultOptions := []Option{WithHeader("Authorization", "Basic x"), WithHeader("Cookie", "s=1"), WithHeader("X-Trace", "1")}

	testCases := []struct {
		name    string
		options []Option
		start   string
	}{
		{name: "BearerAuth/cross", options: bearerOptions, start: "/cross"},
		{name: "BearerAuth/sticky", options: bearerOptions, start: "/sticky"},
		{name: "BearerAuth/x", options: bearerOptions, start: "/x"},
		{name: "BearerAuth/sub", options: bearerOptions, start: "/sub"},
		{name: "defaults/cross", options: defaultOptions, start: "/cross"},
		{name: "defaults/sticky", options: defaultOptions, start: "/sticky"},
		{name: "defaults/x", options: defaultOptions, start: "/x"},
		{name: "defaults/sub", options: defaultOptions, start: "/sub"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMultiHost(t, routes)
			c := m.client(tc.options...)
			fetch(t, c.Get, "http://a.test"+tc.start)

			direct := m.take()

			fetch(t, c.StandardClient().Get, "http://a.test"+tc.start)

			via := m.take()
			for _, key := range []string{"Authorization", "Cookie", "X-Trace"} {
				assert.Equal(t, headerTrail(direct, key), headerTrail(via, key), "%s trail: c.Get (expected) vs StandardClient (actual)", key)
			}
		})
	}
}

func TestStandardClientResponseRequestIsOuterRequest(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{
		"a.test/start": redirectTo("http://a.test/end", http.StatusFound),
	})
	std := bearerClient(m, tokSource()).StandardClient()
	std.Timeout = 0

	var last *http.Request

	std.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		last = req
		return nil
	}
	resp, err := std.Get("http://a.test/start")
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.NotNil(t, last, "CheckRedirect never saw the last hop")
	assert.Same(t, last, resp.Request, "resp.Request should be the last hop the outer client sent")
	assert.Empty(t, resp.Request.Header.Get("Authorization"), "resp.Request carries Authorization added inside the transport")

	req, err := http.NewRequest(http.MethodGet, "http://a.test/end", nil)
	require.NoError(t, err)
	resp, err = std.Do(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.Same(t, req, resp.Request, "without redirects, resp.Request is not the caller's request")
}

type hopRecord struct {
	Host, Path string
	Header     http.Header
}

type multiHost struct {
	hc *http.Client

	mu   sync.Mutex
	hops []hopRecord
}

func (m *multiHost) client(opts ...Option) *Client {
	return fastClient(append([]Option{WithHTTPClient(m.hc)}, opts...)...)
}

func (m *multiHost) take() []hopRecord {
	m.mu.Lock()
	defer m.mu.Unlock()

	hops := m.hops
	m.hops = nil

	return hops
}

func bearerClient(m *multiHost, src TokenSource, opts ...Option) *Client {
	return m.client(append([]Option{WithMiddleware(BearerAuth(src))}, opts...)...)
}

func fetch(t *testing.T, get func(string) (*http.Response, error), url string) int {
	t.Helper()

	resp, err := get(url)
	require.NoError(t, err, "GET %s", url)
	readAndClose(t, resp)

	return resp.StatusCode
}

func headerTrail(hops []hopRecord, key string) []string {
	out := make([]string, 0, len(hops))
	for _, h := range hops {
		out = append(out, h.Host+h.Path+" "+key+"="+h.Header.Get(key))
	}

	return out
}

func newMultiHost(t *testing.T, routes map[string]http.HandlerFunc) *multiHost {
	t.Helper()

	m := &multiHost{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(r.Host)

		m.mu.Lock()
		m.hops = append(m.hops, hopRecord{Host: host, Path: r.URL.Path, Header: r.Header.Clone()})
		m.mu.Unlock()

		if h := routes[host+r.URL.Path]; h != nil {
			h(w, r)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	addr := srv.Listener.Addr().String()
	tr := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}}
	t.Cleanup(tr.CloseIdleConnections)
	m.hc = &http.Client{Transport: tr}

	return m
}

func redirectTo(loc string, code int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, loc, code) }
}

func tokSource() *scriptedSource { return &scriptedSource{tokens: []string{"tok"}} }

func wantTrail(t *testing.T, hops []hopRecord, key string, want ...string) {
	t.Helper()
	assert.Equal(t, want, headerTrail(hops, key), "%s trail", key)
}
