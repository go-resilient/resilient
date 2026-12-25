package resilient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// statusThenOK answers the first fail requests with status and a body naming it, then 200.
func statusThenOK(t *testing.T, fail int32, status int, header http.Header) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)

		if calls.Add(1) <= fail {
			for k, v := range header {
				w.Header()[k] = v
			}

			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"detail":"refused"}`)

			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv, &calls
}

func TestRetryRateLimitedRetriesNonIdempotent429(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			srv, calls := statusThenOK(t, 2, http.StatusTooManyRequests, nil)
			req, err := NewRequest(method, srv.URL, "body")
			require.NoError(t, err)

			resp, err := fastClient(WithRetryRateLimited(true)).DoRequest(req)
			require.NoError(t, err)
			assert.Equal(t, "ok", readAndClose(t, resp))
			assert.EqualValues(t, 3, calls.Load())
		})
	}
}

func TestRetryRateLimitedOffByDefault(t *testing.T) {
	srv, calls := statusThenOK(t, 1, http.StatusTooManyRequests, nil)
	resp, err := fastClient().Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	assert.EqualValues(t, 1, calls.Load(), "a POST's 429 was retried without the option")
}

func TestRetryRateLimitedLeavesOtherFailuresAlone(t *testing.T) {
	t.Run("5xx", func(t *testing.T) {
		srv, calls := statusThenOK(t, 1, http.StatusServiceUnavailable, nil)
		resp, err := fastClient(WithRetryRateLimited(true)).Post(srv.URL, "text/plain", strings.NewReader("x"))
		require.NoError(t, err)
		readAndClose(t, resp)
		assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		assert.EqualValues(t, 1, calls.Load(), "a POST's 503 was retried")
	})

	t.Run("dropped connection", func(t *testing.T) {
		var calls atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)

			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
		}))
		t.Cleanup(srv.Close)

		_, err := fastClient(WithRetryRateLimited(true)).Post(srv.URL, "text/plain", strings.NewReader("x"))
		require.Error(t, err)
		assert.EqualValues(t, 1, calls.Load(), "a POST was retried after its connection dropped")
	})

	t.Run("handler error on a 429", func(t *testing.T) {
		srv, calls := statusThenOK(t, 5, http.StatusTooManyRequests, nil)
		req, err := NewRequest(http.MethodPost, srv.URL, "x")
		require.NoError(t, err)

		sentinel := errors.New("handler")

		req.SetResponseHandler(func(*http.Response) error { return sentinel })

		accept429 := WithCheckRetry(func(_ context.Context, _ *http.Response, err error) (bool, error) {
			return err != nil, nil
		})
		_, err = fastClient(WithRetryRateLimited(true), accept429).DoRequest(req)
		require.ErrorIs(t, err, sentinel)
		assert.EqualValues(t, 1, calls.Load(), "a POST was retried after its handler failed")
	})
}

func TestRetryRateLimitedCheckRetryStillDecides(t *testing.T) {
	srv, calls := statusThenOK(t, 1, http.StatusTooManyRequests, nil)
	never := WithCheckRetry(func(context.Context, *http.Response, error) (bool, error) { return false, nil })
	resp, err := fastClient(WithRetryRateLimited(true), never).Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.EqualValues(t, 1, calls.Load())
}

func TestRetryRateLimitedStandardClient(t *testing.T) {
	srv, calls := statusThenOK(t, 1, http.StatusTooManyRequests, nil)
	resp, err := fastClient(WithRetryRateLimited(true)).StandardClient().Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	assert.Equal(t, "ok", readAndClose(t, resp))
	assert.EqualValues(t, 2, calls.Load())
}

func TestRoundTripperLastResponse(t *testing.T) {
	t.Run("retries exhausted", func(t *testing.T) {
		srv, calls := statusThenOK(t, 100, http.StatusServiceUnavailable, nil)
		c := fastClient(WithRetryMax(1), WithRoundTripperLastResponse(true))

		resp, err := c.StandardClient().Get(srv.URL)
		require.NoError(t, err)
		assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
		assert.Equal(t, `{"detail":"refused"}`, readAndClose(t, resp))
		assert.EqualValues(t, 2, calls.Load())
	})

	t.Run("error propagated policy", func(t *testing.T) {
		srv, _ := statusThenOK(t, 100, http.StatusTooManyRequests, nil)
		c := fastClient(WithRetryMax(1), WithRoundTripperLastResponse(true), WithCheckRetry(ErrorPropagatedRetryPolicy))

		resp, err := c.StandardClient().Get(srv.URL)
		require.NoError(t, err)
		assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
		assert.Equal(t, `{"detail":"refused"}`, readAndClose(t, resp))
	})

	t.Run("retry-after too long", func(t *testing.T) {
		srv, calls := statusThenOK(t, 100, http.StatusTooManyRequests, http.Header{"Retry-After": {"3600"}})
		c := fastClient(WithRoundTripperLastResponse(true))

		resp, err := c.StandardClient().Get(srv.URL)
		require.NoError(t, err)
		assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
		assert.Equal(t, "3600", resp.Header.Get("Retry-After"))
		assert.Equal(t, `{"detail":"refused"}`, readAndClose(t, resp))
		assert.EqualValues(t, 1, calls.Load())
	})

	t.Run("do still returns a RetryError", func(t *testing.T) {
		srv, _ := statusThenOK(t, 100, http.StatusServiceUnavailable, nil)
		c := fastClient(WithRetryMax(1), WithRoundTripperLastResponse(true))

		resp, err := c.Get(srv.URL)

		var rerr *RetryError
		require.ErrorAs(t, err, &rerr)
		require.Nil(t, resp)
		assert.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode)
	})

	t.Run("connection errors still fail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		srv.Close()

		c := fastClient(WithRetryMax(1), WithRoundTripperLastResponse(true))
		resp, err := c.StandardClient().Get(srv.URL) //nolint:bodyclose

		var rerr *RetryError
		require.ErrorAs(t, err, &rerr)
		require.Nil(t, resp)
	})

	t.Run("error handler takes precedence", func(t *testing.T) {
		srv, _ := statusThenOK(t, 100, http.StatusServiceUnavailable, nil)
		sentinel := errors.New("handled")
		c := fastClient(WithRetryMax(0), WithRoundTripperLastResponse(true),
			WithErrorHandler(func(resp *http.Response, _ error, _ int) (*http.Response, error) {
				return resp, sentinel
			}))

		resp, err := c.StandardClient().Get(srv.URL) //nolint:bodyclose
		require.ErrorIs(t, err, sentinel)
		require.Nil(t, resp)
	})

	t.Run("off by default", func(t *testing.T) {
		srv, _ := statusThenOK(t, 100, http.StatusServiceUnavailable, nil)
		_, err := fastClient(WithRetryMax(1)).StandardClient().Get(srv.URL) //nolint:bodyclose

		var rerr *RetryError
		require.ErrorAs(t, err, &rerr)
	})
}
