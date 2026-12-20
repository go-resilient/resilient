package resilient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCircuitBreakerSharesStateAcrossHostSpellings(t *testing.T) {
	for _, tc := range hostSpellings {
		t.Run(tc.name, func(t *testing.T) {
			b := NewCircuitBreaker(WithFailureThreshold(1))

			done, err := b.Allow(httptest.NewRequest(http.MethodGet, tc.first, nil))
			require.NoError(t, err)
			done(nil, errors.New("dial failed"))

			_, err = b.Allow(httptest.NewRequest(http.MethodGet, tc.then, nil))
			require.ErrorIs(t, err, ErrCircuitOpen, "%s opened the circuit, %s should be refused", tc.first, tc.then)
		})
	}
}

func TestCircuitBreakerStateAcceptsAnySpelling(t *testing.T) {
	b := NewCircuitBreaker(WithFailureThreshold(1))

	done, err := b.Allow(httptest.NewRequest(http.MethodGet, "https://example.com/", nil))
	require.NoError(t, err)
	done(nil, errors.New("dial failed"))

	for _, host := range []string{"https://example.com", "https://example.com:443", "HTTPS://EXAMPLE.COM"} {
		require.Equal(t, CircuitOpen, b.State(host), host)
	}
}

func TestRateLimiterSharesStateAcrossHostSpellings(t *testing.T) {
	for _, tc := range hostSpellings {
		t.Run(tc.name, func(t *testing.T) {
			l, _, slept := newTestLimiter()

			first := httptest.NewRequest(http.MethodGet, tc.first, nil)
			l.Update(first, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "10"))

			require.NoError(t, l.Wait(context.Background(), httptest.NewRequest(http.MethodGet, tc.then, nil)))
			require.Equal(t, []time.Duration{10 * time.Second}, *slept,
				"%s reported no quota left, %s should wait for the reset", tc.first, tc.then)
		})
	}
}
