package resilient

import (
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaxResponseBodySizeContentLength(t *testing.T) {
	srv, hits := sizedServer(t, 100, false)
	resp, err := fastClient(WithMaxResponseBodySize(10)).Get(srv.URL)
	require.Nil(t, resp)
	require.ErrorIs(t, err, ErrBodyTooLarge)
	require.ErrorContains(t, err, "100")
	assert.Equal(t, int32(1), hits.Load(), "a too-large body must not be retried")
}

func TestMaxResponseBodySizeChunked(t *testing.T) {
	srv, _ := sizedServer(t, 100, true)
	resp, err := fastClient(WithMaxResponseBodySize(10)).Get(srv.URL)
	require.NoError(t, err, "length unknown up front")

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.ErrorIs(t, err, ErrBodyTooLarge)
	require.LessOrEqual(t, len(b), 10)
}

func TestMaxResponseBodySizeBoundary(t *testing.T) {
	testCases := []struct {
		name    string
		chunked bool
	}{
		{name: "content length", chunked: false},
		{name: "chunked", chunked: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := sizedServer(t, 10, tc.chunked)
			resp, err := fastClient(WithMaxResponseBodySize(10)).Get(srv.URL)
			require.NoError(t, err)
			assert.Len(t, readAndClose(t, resp), 10)

			srv, _ = sizedServer(t, 11, tc.chunked)

			resp, err = fastClient(WithMaxResponseBodySize(10)).Get(srv.URL)
			if err == nil {
				_, err = io.ReadAll(resp.Body)
				resp.Body.Close()
			}

			assert.ErrorIs(t, err, ErrBodyTooLarge, "11 bytes")
		})
	}
}

func TestMaxResponseBodySizeRejectsKnownLength(t *testing.T) {
	testCases := []struct {
		name           string
		options        []Option
		standardClient bool
	}{
		{name: "with timeout", options: []Option{WithMaxResponseBodySize(10), WithTimeout(time.Minute)}},
		{name: "standard client", options: []Option{WithMaxResponseBodySize(10)}, standardClient: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := sizedServer(t, 100, false)
			c := fastClient(tc.options...)

			get := c.Get
			if tc.standardClient {
				get = c.StandardClient().Get
			}

			_, err := get(srv.URL)
			require.ErrorIs(t, err, ErrBodyTooLarge)
		})
	}
}

func TestMaxResponseBodySizeIgnoresHead(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000000")
	}))
	defer srv.Close()

	resp, err := fastClient(WithMaxResponseBodySize(10)).Head(srv.URL)
	require.NoError(t, err, "there is no body to limit")
	resp.Body.Close()
	assert.Equal(t, int64(1000000), resp.ContentLength)
}

func TestMaxResponseBodySizeAllowsWholeBody(t *testing.T) {
	testCases := []struct {
		name         string
		options      []Option
		bodySize     int
		expectedSize int
	}{
		{name: "off by default", bodySize: 1 << 20, expectedSize: 1 << 20},
		{name: "MaxInt64", options: []Option{WithMaxResponseBodySize(math.MaxInt64)}, bodySize: 100, expectedSize: 100},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := sizedServer(t, tc.bodySize, true)
			resp, err := fastClient(tc.options...).Get(srv.URL)
			require.NoError(t, err)
			require.Len(t, readAndClose(t, resp), tc.expectedSize)
		})
	}
}

func TestMaxResponseBodySizeDrainBounded(t *testing.T) {
	url := stalledBodyServer(t, http.StatusOK, "partial")
	c := fastClient(WithRetryMax(0), WithTimeout(0), WithAttemptTimeout(0), WithMaxResponseBodySize(100))
	start := time.Now()
	done := make(chan error, 1)

	go func() {
		_, err := c.Get(url)
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrBodyTooLarge)
	case <-time.After(errorBodyReadTimeout + 2*time.Second):
		require.FailNow(t, "the call is still draining the stalled body")
	}

	assert.Less(t, time.Since(start), errorBodyReadTimeout+timingSlack)
}

func sizedServer(t *testing.T, n int, chunked bool) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		if chunked {
			w.(http.Flusher).Flush()
		}

		_, _ = io.WriteString(w, strings.Repeat("x", n))
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}
