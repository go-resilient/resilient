package resilient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStandardClientTimeoutBoundsRedirectChain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond)

		if n, _ := strconv.Atoi(r.URL.Query().Get("n")); n < 2 {
			http.Redirect(w, r, "/?n="+strconv.Itoa(n+1), http.StatusFound)
			return
		}

		_, _ = w.Write([]byte("done"))
	}))
	t.Cleanup(srv.Close)

	hc := New(WithTimeout(time.Second), WithAttemptTimeout(0), WithRetryMax(0)).StandardClient()

	start := time.Now()
	resp, err := hc.Get(srv.URL)

	if resp != nil {
		resp.Body.Close()
	}

	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 1100*time.Millisecond)
}
