package resilient

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRateLimiterWaitersSpreadPastReset(t *testing.T) {
	clk := newFakeClock()
	stop := errors.New("stop")

	var slept []time.Duration

	l := NewHeaderRateLimiter()
	l.now = clk.now
	l.sleep = func(_ context.Context, d time.Duration) error {
		slept = append(slept, d)
		return stop
	}

	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "10"))

	for range 50 {
		require.ErrorIs(t, l.Wait(context.Background(), req), stop)
	}

	seen := map[time.Duration]bool{}

	for _, d := range slept {
		require.GreaterOrEqual(t, d, 10*time.Second)
		require.LessOrEqual(t, d, 11*time.Second)
		seen[d] = true
	}

	assert.Greater(t, len(seen), 25, "waiters wake at %d distinct times of 50", len(seen))
}

func TestReservationSentWithoutResponseReleasesInFlight(t *testing.T) {
	l, _, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	reportTo(l, hostA, 5, time.Hour)

	for range 3 {
		mustReserve(t, l, req).settle(req, nil, true)
	}

	wantLimiterState(t, l, hostA, []int64{2}, 0)
}
