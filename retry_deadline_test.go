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

func TestRetryGivesUpWhenBackoffPassesDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Reason", "maintenance")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("down for maintenance"))
	}))
	t.Cleanup(srv.Close)

	c := New(WithRetryMax(3), WithRetryWait(time.Second, time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	req, err := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)

	start := time.Now()
	_, err = c.DoRequest(req)
	elapsed := time.Since(start)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, 250*time.Millisecond, "slept towards a deadline no retry could beat")
	assert.Equal(t, 1, rerr.Attempts)
	assert.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode)
	assert.Equal(t, "maintenance", rerr.Header.Get("X-Reason"))
	assert.Equal(t, "down for maintenance", string(rerr.Body))
}
