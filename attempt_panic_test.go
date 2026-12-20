package resilient

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAttemptPanicReleasesBreakerAndLimiter(t *testing.T) {
	var fail atomic.Bool

	fail.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	require.NoError(t, err)

	breaker, clk := newTestBreaker(WithFailureThreshold(1), WithOpenDuration(time.Minute))
	limiter, _, _ := newTestLimiter()
	reportTo(limiter, hostKey(u), 100, time.Hour)

	var panicNext atomic.Bool

	c := New(
		WithRetryMax(0),
		WithCircuitBreaker(breaker),
		WithRateLimiter(limiter),
		WithRequestLogHook(func(*slog.Logger, *http.Request, int) {
			if panicNext.Load() {
				panic("hook failed")
			}
		}),
	)

	_, err = c.Get(srv.URL)
	require.Error(t, err, "the 503 opens the circuit")

	clk.advance(time.Minute + time.Second)
	fail.Store(false)
	panicNext.Store(true)

	require.Panics(t, func() { _, _ = c.Get(srv.URL) }, "the probe's hook panics")

	panicNext.Store(false)

	_, inFlight := limiterState(limiter, hostKey(u))
	require.Zero(t, inFlight, "the panicking attempt's reservation is released")

	resp, err := c.Get(srv.URL)
	require.NoError(t, err, "the probe slot is released, so a new probe is sent")

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}
