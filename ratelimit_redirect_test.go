package resilient

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeaderRateLimiterStandardClientRedirectCreditsHop(t *testing.T) {
	testCases := []struct {
		name   string
		target string
	}{
		{name: "cross-domain", target: "http://b.test/dst"},
		{name: "subdomain", target: "http://api.a.test/dst"},
		{name: "same host", target: "http://a.test/dst"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{
				"a.test/start":   slidingRedirect(tc.target),
				"a.test/dst":     slidingLimit,
				"api.a.test/dst": slidingLimit,
				"b.test/dst":     slidingLimit,
			})
			l := NewHeaderRateLimiter(WithMaxWait(0))
			sc := m.client(WithRateLimiter(l), WithRetryMax(0)).StandardClient()

			for i := range 300 {
				require.Equal(t, http.StatusOK, fetchErr(t, sc.Get, tc.target), "direct request %d", i)
			}

			for i := range 300 {
				require.Equal(t, http.StatusOK, fetchErr(t, sc.Get, "http://a.test/start"), "redirected request %d", i)
			}

			l.mu.Lock()
			defer l.mu.Unlock()

			for _, host := range []string{"http://a.test", hostKey(mustParseURL(t, tc.target))} {
				h := l.hosts[host]
				if !assert.NotNil(t, h, "%s: not tracked, want its sliding window", host) {
					continue
				}

				assert.Zero(t, h.inFlight, "%s: inFlight after every request was answered", host)
			}
		})
	}
}

func fetchErr(t *testing.T, get func(string) (*http.Response, error), url string) int {
	t.Helper()

	resp, err := get(url)
	require.NotErrorIs(t, err, ErrRateLimited, "GET %s: rate limited locally while the server has units", url)
	require.NoError(t, err, "GET %s", url)
	drainBody(resp.Body)

	return resp.StatusCode
}

func slidingLimit(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("RateLimit-Remaining", "100")
	w.Header().Set("RateLimit-Reset", "60")
}

func slidingRedirect(loc string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		slidingLimit(w, r)
		http.Redirect(w, r, loc, http.StatusFound)
	}
}
