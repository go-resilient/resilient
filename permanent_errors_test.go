package resilient

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckRedirectErrorNotRetried(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	refused := errors.New("no redirects please")

	var log attemptLog

	c := New(
		WithRetryMax(3), WithRetryWait(time.Millisecond, time.Millisecond), WithAttemptHook(log.hook),
		WithHTTPClient(&http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return refused }}),
	)

	_, err := c.Get(srv.URL)
	require.ErrorIs(t, err, refused)
	assert.Len(t, log.all(), 1, "attempts")
}

func TestInvalidRequestNotRetried(t *testing.T) {
	cases := map[string]func(c *Client) error{
		"no host": func(c *Client) error {
			_, err := c.Get("http:///x")
			return err
		},
		"nil URL": func(c *Client) error {
			_, err := c.Do(&http.Request{Method: http.MethodGet, Header: http.Header{}})
			return err
		},
	}

	for name, send := range cases {
		t.Run(name, func(t *testing.T) {
			var log attemptLog

			c := New(WithRetryMax(3), WithRetryWait(time.Millisecond, time.Millisecond), WithAttemptHook(log.hook))

			require.Error(t, send(c))
			assert.LessOrEqual(t, len(log.all()), 1, "attempts")
		})
	}
}
