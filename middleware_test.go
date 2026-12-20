package resilient

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMiddlewareOrder(t *testing.T) {
	srv := echoServer(t)

	var (
		mu  sync.Mutex
		log []string
	)

	c := fastClient(WithMiddleware(recording("a", &mu, &log)), WithMiddleware(recording("b", &mu, &log), nil))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, []string{"a>", "b>", "<b", "<a"}, log)
}

func TestMiddlewareRunsPerAttempt(t *testing.T) {
	srv, _ := failThenOK(t, 2, http.StatusServiceUnavailable)

	var calls atomic.Int32

	count := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls.Add(1)
			return next.RoundTrip(req)
		})
	}
	resp, err := fastClient(WithMiddleware(count)).Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, int32(3), calls.Load(), "middleware runs for each of 3 attempts")
}

func TestMiddlewareSeesPreparedRequestAndCanAddHeaders(t *testing.T) {
	srv := echoServer(t)

	var sawDefault string

	addHeader := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			sawDefault = req.Header.Get("X-Default")
			r := req.Clone(req.Context())
			r.Header.Set("X-From-Middleware", "yes")

			return next.RoundTrip(r)
		})
	}
	c := fastClient(WithHeader("X-Default", "d"), WithMiddleware(addHeader))
	req, _ := NewRequest(http.MethodGet, srv.URL, nil)
	resp, err := c.DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, "d", sawDefault)
	require.Equal(t, "yes", resp.Header.Get("Echo-X-From-Middleware"))
	require.Empty(t, req.Header.Get("X-From-Middleware"), "the caller's request was modified")
}

func TestMiddlewareThroughStandardClient(t *testing.T) {
	srv := echoServer(t)

	var calls atomic.Int32

	count := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls.Add(1)
			return next.RoundTrip(req)
		})
	}
	resp, err := fastClient(WithMiddleware(count)).StandardClient().Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, int32(1), calls.Load(), "middleware runs once through StandardClient")
}

var _ http.RoundTripper = RoundTripFunc(nil)

func recording(name string, mu *sync.Mutex, log *[]string) Middleware {
	return func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()

			*log = append(*log, name+">")
			mu.Unlock()

			resp, err := next.RoundTrip(req)

			mu.Lock()

			*log = append(*log, "<"+name)
			mu.Unlock()

			return resp, err
		})
	}
}
