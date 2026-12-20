package resilient

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A response whose body is read to the end after a newer response for the same request was stored doesn't replace it:
// the cache keeps the response to the latest request (RFC 9111 §4.3.3 and §4, by the time each request was sent).
func TestCacheLateStoreOfOlderResponseKeepsNewer(t *testing.T) {
	var sent atomic.Int32

	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := fmt.Sprintf("v%d", sent.Add(1))
		h := http.Header{}
		h.Set(HeaderCacheControl, "max-age=600")

		return &http.Response{
			StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader(body)),
			ContentLength: int64(len(body)), Request: req,
		}, nil
	})

	clk := newFakeClock()
	ct := NewCacheTransport(next, NewMemoryCache(10), WithFreshness()).(*cacheTransport)
	ct.now = clk.now
	hc := &http.Client{Transport: ct}

	get := func() *http.Response {
		req, err := http.NewRequest(http.MethodGet, "http://example.com/x", nil)
		require.NoError(t, err)

		resp, err := hc.Do(req)
		require.NoError(t, err)

		return resp
	}

	older := get()

	clk.advance(time.Second)

	newer := get()
	body, err := io.ReadAll(newer.Body)
	require.NoError(t, err)
	require.Equal(t, "v2", string(body))
	newer.Body.Close()

	body, err = io.ReadAll(older.Body)
	require.NoError(t, err)
	require.Equal(t, "v1", string(body))
	older.Body.Close()

	resp := get()
	body, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()

	require.True(t, FromCache(resp), "served from the cache")
	require.Equal(t, "v2", string(body), "the older response replaced the newer one")
}
