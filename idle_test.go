package resilient

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloseIdleConnections(t *testing.T) {
	std := func(c *Client) (func(string) (*http.Response, error), func()) {
		hc := c.StandardClient()
		return hc.Get, hc.CloseIdleConnections
	}

	direct := func(c *Client) (func(string) (*http.Response, error), func()) { return c.Get, c.CloseIdleConnections }
	for name, tc := range map[string]struct {
		c   *Client
		use func(*Client) (func(string) (*http.Response, error), func())
	}{
		"Client":             {New(), direct},
		"ETag cache":         {New(WithETagCache(NewMemoryCache(4))), direct},
		"coalescing":         {New(WithETagCache(NewMemoryCache(4), WithCoalescing())), direct},
		"SSRF guard":         {New(WithSSRFGuard(WithSSRFAllow(loopback))), direct},
		"StandardClient":     {New(), std},
		"StandardClient+tag": {New(WithETagCache(NewMemoryCache(4))), std},
	} {
		t.Run(name, func(t *testing.T) {
			url, conns := connServer(t)
			get, closeIdle := tc.use(tc.c)
			getOK(t, get, url)
			getOK(t, get, url)
			require.Equal(t, int32(1), conns.Load(), "connections before closing")
			closeIdle()
			getOK(t, get, url)
			assert.Equal(t, int32(2), conns.Load(), "connections after closing")
		})
	}
}

func TestCloseIdleConnectionsBeforeUse(t *testing.T) {
	(&Client{}).CloseIdleConnections()
	(&http.Client{Transport: &RoundTripper{}}).CloseIdleConnections()
}

func TestExhaustedRetriesKeepIdleConnections(t *testing.T) {
	for _, path := range []string{"/drop", "/503", "/429"} {
		t.Run(path, func(t *testing.T) {
			other, conns := connServer(t)
			bad, _ := connServer(t)
			c := fastClient(WithRetryMax(1))
			getOK(t, c.Get, other)
			_, err := c.Get(bad + path)
			require.Error(t, err)
			getOK(t, c.Get, other)
			assert.Equal(t, int32(1), conns.Load(), "connections")
		})
	}
}

func connServer(t *testing.T) (string, *atomic.Int32) {
	t.Helper()

	var conns atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/drop":
			panic(http.ErrAbortHandler)
		case "/503":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/429":
			w.WriteHeader(http.StatusTooManyRequests)
		}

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
