package resilient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContextMethodsPassTheContextToEveryAttempt(t *testing.T) {
	for _, tc := range contextCalls {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, tc.body, string(b))
				assert.Equal(t, tc.ctype, r.Header.Get("Content-Type"))

				if hits.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			defer srv.Close()

			var seen []any

			mw := func(next http.RoundTripper) http.RoundTripper {
				return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
					seen = append(seen, r.Context().Value(ctxKey{}))
					return next.RoundTrip(r)
				})
			}
			c := fastClient(WithMiddleware(mw), WithRetryNonIdempotent(true))
			ctx := context.WithValue(context.Background(), ctxKey{}, "v")

			resp, err := tc.call(c, ctx, srv.URL)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, []any{"v", "v"}, seen, "both attempts carry the caller's context")
		})
	}
}

func TestContextMethodsStopOnACancelledContext(t *testing.T) {
	for _, tc := range contextCalls {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
			defer srv.Close()

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			resp, err := tc.call(fastClient(), ctx, srv.URL)
			if resp != nil {
				_ = resp.Body.Close()
			}

			require.ErrorIs(t, err, context.Canceled)
			assert.Zero(t, hits.Load(), "nothing is sent")
		})
	}
}

func TestPostWithContextClosesTheBody(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	body := &closingBody{Reader: strings.NewReader("payload")}
	_, err := New().PostWithContext(ctx, "http://127.0.0.1:1", "text/plain", body)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, body.closed)
}

type ctxKey struct{}

type contextCall struct {
	name   string
	method string
	body   string
	ctype  string
	call   func(c *Client, ctx context.Context, u string) (*http.Response, error)
}
