package resilient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientTimeoutCountsAsFailure(t *testing.T) {
	srv := hungServer(t)
	cb := NewCircuitBreaker(WithFailureThreshold(3))

	c := fastClient(WithRetryMax(0), WithTimeout(50*time.Millisecond), WithCircuitBreaker(cb))
	for i := range 3 {
		_, err := c.Get(srv.URL)
		require.ErrorIsf(t, err, context.DeadlineExceeded, "Get %d", i)
	}

	require.Equal(t, CircuitOpen, cb.State(srv.URL), "circuit after 3 attempts killed by Client.Timeout")
	_, err := c.Get(srv.URL)
	require.ErrorIs(t, err, ErrCircuitOpen, "4th Get")
}

func TestCallerDeadlineIsNotCounted(t *testing.T) {
	testCases := []struct {
		name    string
		options []Option
	}{
		{name: "without Timeout"},
		{name: "with a longer Timeout", options: []Option{WithTimeout(time.Minute)}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := hungServer(t)
			cb := NewCircuitBreaker(WithFailureThreshold(1))
			c := fastClient(append([]Option{WithRetryMax(0), WithCircuitBreaker(cb)}, tc.options...)...)

			for i := range 3 {
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				req, err := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
				require.NoError(t, err)
				_, err = c.DoRequest(req)

				cancel()
				require.ErrorIsf(t, err, context.DeadlineExceeded, "Do %d", i)
			}

			require.Equal(t, CircuitClosed, cb.State(srv.URL),
				"the caller's own deadline says nothing about the server")
		})
	}
}

func TestBreakerAllowSeesCallerContext(t *testing.T) {
	srv, _ := hitCounter(t)
	cb := &ctxBreaker{}
	c := fastClient(WithTimeout(time.Minute), WithCircuitBreaker(cb))

	type key struct{}

	ctx := context.WithValue(context.Background(), key{}, "v")
	req, err := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := c.DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Len(t, cb.ctxs, 1, "Allow calls")
	got := cb.ctxs[0]
	_, hasDeadline := got.Deadline()
	assert.False(t, hasDeadline, "Allow's request carries Client.Timeout's deadline, want the caller's context")
	assert.Equal(t, "v", got.Value(key{}), "Allow's request lost the caller's context values")
}

type ctxBreaker struct{ ctxs []context.Context }

func (b *ctxBreaker) Allow(req *http.Request) (func(*http.Response, error), error) {
	b.ctxs = append(b.ctxs, req.Context())
	return func(*http.Response, error) {}, nil
}

func hungServer(t *testing.T) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	return srv
}
