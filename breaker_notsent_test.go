package resilient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAttemptTimeoutInMiddlewareIsNotSent(t *testing.T) {
	src := &ctxBoundTokens{d: 100 * time.Millisecond}
	assertNotSentPost(t, src, &src.calls)
}

func TestDeadAttemptContextAtTerminalIsNotSent(t *testing.T) {
	src := &ctxDeafTokens{d: 60 * time.Millisecond}
	assertNotSentPost(t, src, &src.calls)
}

func TestSendAttemptRefusesDeadContext(t *testing.T) {
	passThrough := func(next http.RoundTripper) http.RoundTripper { return next }

	testCases := []struct {
		name       string
		middleware []Middleware
		bare       bool
	}{
		{name: "no middleware", middleware: nil, bare: false},
		{name: "middleware", middleware: []Middleware{passThrough}, bare: false},
		{name: "bare hop", middleware: []Middleware{passThrough}, bare: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, hits := hitCounter(t)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			body := &closeFlagBody{}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, body)
			require.NoError(t, err)

			c := &Client{Middleware: tc.middleware}
			resp, err := c.sendAttempt(srv.Client(), req, tc.bare)
			require.Nil(t, resp)
			assert.ErrorIs(t, err, ErrRequestNotSent)
			assert.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, int32(0), hits.Load(), "server requests")
			assert.True(t, body.closed.Load(), "request body not closed")
		})
	}
}

func TestDoWithCancelledContextStillReportsCancellation(t *testing.T) {
	srv, hits := hitCounter(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req, err := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)

	cb := NewCircuitBreaker(WithFailureThreshold(1))
	_, err = fastClient(WithCircuitBreaker(cb)).DoRequest(req)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(0), hits.Load(), "requests sent")
	require.Equal(t, CircuitClosed, cb.State(srv.URL))
}

type closeFlagBody struct{ closed atomic.Bool }

func (b *closeFlagBody) Close() error {
	b.closed.Store(true)
	return nil
}

func (b *closeFlagBody) Read([]byte) (int, error) { return 0, io.EOF }

type ctxBoundTokens struct {
	d     time.Duration
	calls atomic.Int32
}

func (s *ctxBoundTokens) Token(ctx context.Context, _ string) (string, error) {
	s.calls.Add(1)

	select {
	case <-time.After(s.d):
		return "tok", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

type ctxDeafTokens struct {
	d     time.Duration
	calls atomic.Int32
}

func (s *ctxDeafTokens) Token(context.Context, string) (string, error) {
	s.calls.Add(1)
	time.Sleep(s.d)

	return "tok", nil
}

func assertNotSentPost(t *testing.T, src TokenSource, calls *atomic.Int32) {
	t.Helper()
	srv, hits := hitCounter(t)
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	c := fastClient(WithRetryMax(2), WithAttemptTimeout(20*time.Millisecond),
		WithCircuitBreaker(cb), WithMiddleware(BearerAuth(src)))
	_, err := c.Post(srv.URL, "text/plain", strings.NewReader("x"))
	assert.ErrorIs(t, err, ErrAttemptTimeout)
	assert.ErrorIs(t, err, ErrRequestNotSent)
	assert.NotErrorIs(t, err, ErrCircuitOpen)
	assert.Equal(t, int32(3), calls.Load(), "token source calls: nothing was sent, so the POST is safe to retry")
	assert.Equal(t, int32(0), hits.Load(), "server requests")
	assert.Equal(t, CircuitClosed, cb.State(srv.URL), "the host was never contacted")
}

func hitCounter(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}
