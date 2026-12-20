package resilient

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResponseHandlerFailureIsRetried(t *testing.T) {
	srv, hits := truncatingServer(t, 2)

	var body string

	resp, err := fastClient().DoRequest(handled(t, http.MethodGet, srv.URL, readInto(&body)))
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "ok", body)
	assert.Equal(t, int32(3), hits.Load(), "server hits")
}

func TestResponseHandlerFailureExhaustsRetries(t *testing.T) {
	srv, hits := truncatingServer(t, 100)

	var body string

	resp, err := fastClient(WithRetryMax(2)).DoRequest(handled(t, http.MethodGet, srv.URL, readInto(&body)))
	require.Nil(t, resp)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Equal(t, 3, rerr.Attempts)
	assert.Equal(t, http.StatusOK, rerr.StatusCode)
	assert.Equal(t, int32(3), hits.Load(), "server hits")
}

func TestResponseHandlerFailureDoesNotRepeatUnsafeRequests(t *testing.T) {
	failed := errors.New("handler failed")
	for name, tc := range map[string]struct {
		err  error
		opts []Option
		hits int32
	}{
		"default":             {failed, nil, 1},
		"nested unsent error": {fmt.Errorf("nested: %w", ErrRequestNotSent), nil, 1},
		"opted in":            {failed, []Option{WithRetryNonIdempotent(true), WithRetryMax(2)}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			srv, hits := hitServer(t)
			req := handled(t, http.MethodPost, srv.URL, func(*http.Response) error { return tc.err })
			resp, err := fastClient(tc.opts...).DoRequest(req)
			require.Nil(t, resp)
			require.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.hits, hits.Load(), "server hits")
		})
	}
}

func TestResponseHandlerRunsOnlyOnAcceptedResponses(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader([]int{http.StatusServiceUnavailable, http.StatusNotFound}[hits.Add(1)-1])
	}))
	t.Cleanup(srv.Close)

	var seen []int

	resp, err := fastClient().DoRequest(handled(t, http.MethodGet, srv.URL, func(resp *http.Response) error {
		seen = append(seen, resp.StatusCode)
		return nil
	}))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, []int{http.StatusNotFound}, seen)
}

func TestResponseHandlerLeavesBodyToCaller(t *testing.T) {
	srv, _ := hitServer(t)
	resp, err := fastClient().DoRequest(handled(t, http.MethodGet, srv.URL, func(*http.Response) error { return nil }))
	require.NoError(t, err)

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "ok", string(b))
}

func TestResponseHandlerBodyIsLimited(t *testing.T) {
	for name, chunked := range map[string]bool{"Content-Length": false, "chunked": true} {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)

				if chunked {
					w.(http.Flusher).Flush()
				}

				_, _ = io.WriteString(w, "too long")
			}))
			t.Cleanup(srv.Close)

			var body string

			_, err := fastClient(WithMaxResponseBodySize(3)).DoRequest(handled(t, http.MethodGet, srv.URL, readInto(&body)))
			require.ErrorIs(t, err, ErrBodyTooLarge)
			assert.LessOrEqual(t, len(body), 3)
			assert.Equal(t, int32(1), hits.Load(), "the body would be too large again, so it is not retried")
		})
	}
}

func TestResponseHandlerIsBoundByTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	var body string

	_, err := fastClient(WithTimeout(50 * time.Millisecond)).DoRequest(handled(t, http.MethodGet, srv.URL, readInto(&body)))
	require.ErrorContains(t, err, "deadline exceeded")
}

func TestResponseHandlerSurvivesWithContextAndCanBeRemoved(t *testing.T) {
	srv, _ := hitServer(t)
	calls := 0

	req := handled(t, http.MethodGet, srv.URL, func(*http.Response) error { calls++; return nil })
	for range 2 {
		resp, err := fastClient(WithHeader("X-Test", "1")).DoRequest(req.WithContext(t.Context()))
		require.NoError(t, err)
		resp.Body.Close()
		req.SetResponseHandler(nil)
	}

	assert.Equal(t, 1, calls)
}

func truncatingServer(t *testing.T, n int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) <= n {
			w.Header().Set("Content-Length", "10")
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}

func readInto(body *string) ResponseHandlerFunc {
	return func(resp *http.Response) error {
		defer resp.Body.Close()

		b, err := io.ReadAll(resp.Body)
		*body = string(b)

		return err
	}
}

func handled(t *testing.T, method, url string, fn ResponseHandlerFunc) *Request {
	t.Helper()

	req, err := NewRequest(method, url, nil)
	require.NoError(t, err)
	req.SetResponseHandler(fn)

	return req
}
