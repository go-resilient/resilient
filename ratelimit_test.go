package resilient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseRateLimit(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	testCases := []struct {
		name              string
		header            http.Header
		expectedRemaining int64
		expectedReset     time.Time
		expectedOK        bool
	}{
		{
			name:              "IETF separate",
			header:            http.Header{"Ratelimit-Remaining": {"5"}, "Ratelimit-Reset": {"30"}},
			expectedRemaining: 5,
			expectedReset:     now.Add(30 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "combined structured, most restrictive",
			header:            http.Header{"Ratelimit": {`"default";r=50;t=30, "burst";r=0;t=2`}},
			expectedRemaining: 0,
			expectedReset:     now.Add(2 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "combined structured, tie takes longest",
			header:            http.Header{"Ratelimit": {`"a";r=0;t=5, "b";r=0;t=9`}},
			expectedRemaining: 0,
			expectedReset:     now.Add(9 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "combined structured, split lines",
			header:            http.Header{"Ratelimit": {`"a";r=7;t=5`, `"b";r=3;t=8`}},
			expectedRemaining: 3,
			expectedReset:     now.Add(8 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "combined structured, unquoted name",
			header:            http.Header{"Ratelimit": {`default;r=4;t=6`}},
			expectedRemaining: 4,
			expectedReset:     now.Add(6 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "combined dictionary (draft-07)",
			header:            http.Header{"Ratelimit": {"limit=100, remaining=50, reset=5"}},
			expectedRemaining: 50,
			expectedReset:     now.Add(5 * time.Second),
			expectedOK:        true,
		},
		{
			name:              "X-RateLimit epoch seconds",
			header:            http.Header{"X-Ratelimit-Remaining": {"10"}, "X-Ratelimit-Reset": {"1700000060"}},
			expectedRemaining: 10,
			expectedReset:     now.Add(time.Minute),
			expectedOK:        true,
		},
		{
			name:              "X-RateLimit epoch millis",
			header:            http.Header{"X-Ratelimit-Remaining": {"1"}, "X-Ratelimit-Reset": {"1700000060000"}},
			expectedRemaining: 1,
			expectedReset:     now.Add(time.Minute),
			expectedOK:        true,
		},
		{
			name:              "X-RateLimit-Reset-After fractional",
			header:            http.Header{"X-Ratelimit-Remaining": {"0"}, "X-Ratelimit-Reset-After": {"1.5"}},
			expectedRemaining: 0,
			expectedReset:     now.Add(1500 * time.Millisecond),
			expectedOK:        true,
		},
		{
			name:              "X-Rate-Limit (Twitter)",
			header:            http.Header{"X-Rate-Limit-Remaining": {"3"}, "X-Rate-Limit-Reset": {"1700000030"}},
			expectedRemaining: 3,
			expectedReset:     now.Add(30 * time.Second),
			expectedOK:        true,
		},
		{
			name: "combined wins over X-",
			header: http.Header{
				"Ratelimit": {`"p";r=1;t=4`}, "X-Ratelimit-Remaining": {"99"}, "X-Ratelimit-Reset": {"1"},
			},
			expectedRemaining: 1,
			expectedReset:     now.Add(4 * time.Second),
			expectedOK:        true,
		},
		{
			name: "malformed combined falls through",
			header: http.Header{
				"Ratelimit": {`"p";r=x;t=4`}, "Ratelimit-Remaining": {"2"}, "Ratelimit-Reset": {"3"},
			},
			expectedRemaining: 2,
			expectedReset:     now.Add(3 * time.Second),
			expectedOK:        true,
		},
		{name: "none", header: http.Header{}},
		{name: "remaining without reset", header: http.Header{"Ratelimit-Remaining": {"5"}}},
		{name: "negative remaining", header: http.Header{"Ratelimit-Remaining": {"-1"}, "Ratelimit-Reset": {"3"}}},
		{name: "signed reset", header: http.Header{"Ratelimit-Remaining": {"1"}, "Ratelimit-Reset": {"+3"}}},
		{name: "exponent reset", header: http.Header{"Ratelimit-Remaining": {"1"}, "Ratelimit-Reset": {"1e3"}}},
		{name: "text reset", header: http.Header{"Ratelimit-Remaining": {"1"}, "Ratelimit-Reset": {"soon"}}},
		{name: "two dots", header: http.Header{"Ratelimit-Remaining": {"1"}, "Ratelimit-Reset": {"1.2.3"}}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			rem, reset, ok := parseRateLimit(tc.header, now)
			require.Equal(t, tc.expectedOK, ok)
			require.Equal(t, tc.expectedRemaining, rem)
			require.WithinDuration(t, tc.expectedReset, reset, 0)
		})
	}
}

func TestHeaderRateLimiterNoState(t *testing.T) {
	l, _, slept := newTestLimiter()
	require.NoError(t, l.Wait(context.Background(), getReq(t, hostA)))
	require.Empty(t, *slept, "want immediate")
}

func TestHeaderRateLimiterWaitsForReset(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "2", "RateLimit-Reset", "10"))

	for range 2 {
		require.NoError(t, l.Wait(context.Background(), req))
	}

	require.Empty(t, *slept, "slept with quota remaining")
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{10 * time.Second}, *slept, "want one 10s wait for the reset")
	require.NoError(t, l.Wait(context.Background(), req), "after reset")
	require.Len(t, *slept, 1, "after reset: state should be cleared")
}

func TestHeaderRateLimiterFailsFastBeyondMaxWait(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "120"))
	err := l.Wait(context.Background(), req)
	require.ErrorIs(t, err, ErrRateLimited)
	require.ErrorContains(t, err, hostA)
	require.Empty(t, *slept, "want an immediate error")
}

func TestHeaderRateLimiterMaxWait(t *testing.T) {
	l, _, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "120"))
	require.NoError(t, l.Wait(context.Background(), req), "unlimited")
	require.Equal(t, []time.Duration{2 * time.Minute}, *slept, "unlimited: want a 2m wait")

	l, _, slept = newTestLimiter(WithMaxWait(0))
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "1"))
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "MaxWait 0: want fail fast")
	require.Empty(t, *slept, "MaxWait 0: want fail fast")
}

func TestHeaderRateLimiterContextCancelled(t *testing.T) {
	l, _, _ := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "5"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, l.Wait(ctx, req), context.Canceled)
}

func TestHeaderRateLimiterRetryAfter(t *testing.T) {
	testCases := []struct {
		name          string
		options       []RateLimiterOption
		responses     []*http.Response
		expectedSlept []time.Duration
	}{
		{
			name:          "Retry-After alone",
			responses:     []*http.Response{rateLimited(429, "Retry-After", "5")},
			expectedSlept: []time.Duration{5 * time.Second},
		},
		{
			name: "shorter Retry-After does not cut a later reset",
			responses: []*http.Response{
				rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "30"),
				rateLimited(503, "Retry-After", "5"),
			},
			expectedSlept: []time.Duration{30 * time.Second},
		},
		{
			name:    "shorter Retry-After keeps the pause",
			options: []RateLimiterOption{WithMaxWait(-1)},
			responses: []*http.Response{
				rateLimited(429, "Retry-After", "30"),
				rateLimited(503, "Retry-After", "5"),
			},
			expectedSlept: []time.Duration{30 * time.Second},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			l, _, slept := newTestLimiter(tc.options...)

			req := getReq(t, hostA)
			for _, resp := range tc.responses {
				l.Update(req, resp)
			}

			require.NoError(t, l.Wait(context.Background(), req))
			require.Equal(t, tc.expectedSlept, *slept)
		})
	}
}

func TestHeaderRateLimiterKeepsStateWithoutHeaders(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "5"))
	l.Update(req, rateLimited(200))
	l.Update(req, nil)
	require.NoError(t, l.Wait(context.Background(), req))
	require.Len(t, *slept, 1, "responses without headers must keep the quota")
}

func TestHeaderRateLimiterIsPerHost(t *testing.T) {
	l, _, slept := newTestLimiter(WithMaxWait(0))
	l.Update(getReq(t, hostA), rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "5"))
	require.NoError(t, l.Wait(context.Background(), getReq(t, "http://b.test")), "other host limited")
	require.Empty(t, *slept, "other host limited")
	require.ErrorIs(t, l.Wait(context.Background(), getReq(t, "HTTP://A.TEST/other")), ErrRateLimited,
		"same host, different path/case")
}

func TestHeaderRateLimiterConcurrentDecrement(t *testing.T) {
	l, _, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))

	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)

	passed, limited := 0, 0

	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			err := l.Wait(context.Background(), req)

			mu.Lock()
			defer mu.Unlock()

			if err == nil {
				passed++
			} else if errors.Is(err, ErrRateLimited) {
				limited++
			}
		}()
	}

	wg.Wait()
	require.Equal(t, 3, passed, "passed")
	require.Equal(t, 2, limited, "limited")
}

func TestHeaderRateLimiterStaleUpdateKeepsLocalAccounting(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "2", "RateLimit-Reset", "60"))

	for range 2 {
		require.NoError(t, l.Wait(context.Background(), req))
	}

	clk.advance(1400 * time.Millisecond)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "1", "RateLimit-Reset", "59"))
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "C admitted on a unit B already spent")
}

func TestHeaderRateLimiterForgetsExpiredHosts(t *testing.T) {
	l, clk, _ := newTestLimiter()
	for i := range 200 {
		l.Update(getReq(t, fmt.Sprintf("http://h%d.test", i)), rateLimited(200, "RateLimit-Remaining", "5", "RateLimit-Reset", "1"))
	}

	clk.advance(2 * time.Second)

	for i := range 200 {
		l.Update(getReq(t, fmt.Sprintf("http://new%d.test", i)), rateLimited(200, "RateLimit-Remaining", "5", "RateLimit-Reset", "60"))
	}

	l.mu.Lock()
	n := len(l.hosts)
	l.mu.Unlock()
	require.LessOrEqual(t, n, 250, "expired quotas are never forgotten")
}

func TestHeaderRateLimiterRetryAfterPausesOnly(t *testing.T) {
	l, clk, slept := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", epochAt(clk, time.Hour)))
	l.Update(req, rateLimited(503, "Retry-After", "5"))
	clk.advance(time.Second)
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "during the 5s pause")
	clk.advance(5 * time.Second)
	require.Equal(t, 100, admitN(t, l, hostA, 100),
		"after the pause: Retry-After locked out a window with 4999 units")
	require.Empty(t, *slept, "after the pause")
}

func TestHeaderRateLimiterRetryAfterAppliesQuotaHeaders(t *testing.T) {
	l, clk, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	reset := epochAt(clk, time.Hour)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", reset))
	l.Update(req, rateLimited(429, "Retry-After", "60", "X-RateLimit-Remaining", "4998", "X-RateLimit-Reset", reset))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{time.Minute}, *slept, "want exactly one 60s pause")
}

func TestHeaderRateLimiterIndependentWindows(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", epochAt(clk, time.Hour)))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "29", "X-RateLimit-Reset", epochAt(clk, time.Minute)))
	require.Equal(t, 29, admitN(t, l, hostA, 100), "want the search window's units")
	clk.advance(61 * time.Second)
	require.Equal(t, 100, admitN(t, l, hostA, 100),
		"after the search window reset: the core window has ~4970 units left")
}

func TestHeaderRateLimiterKeepsExhaustedShortWindow(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	search := epochAt(clk, time.Minute)
	l.Update(req, rateLimited(403, "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", search))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", epochAt(clk, time.Hour)))
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited,
		"core report erased the exhausted search window")
	l.Update(req, rateLimited(403, "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", search))
	clk.advance(61 * time.Second)
	require.NoError(t, l.Wait(context.Background(), req),
		"after the search window reset: the host is locked until the core reset")
}

func TestHeaderRateLimiterIgnoresExpiredReport(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	start := clk.now()
	w1 := strconv.FormatInt(start.Add(time.Hour).Unix(), 10)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "3", "X-RateLimit-Reset", w1))
	clk.advance(time.Hour + time.Second)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", strconv.FormatInt(start.Add(2*time.Hour).Unix(), 10)))
	clk.advance(time.Second)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", w1))
	require.NoError(t, l.Wait(context.Background(), req), "a report for a window that already reset locked the host")
}

func TestHeaderRateLimiterLateRelativeReport(t *testing.T) {
	testCases := []struct {
		name         string
		firstHeaders []string
		staleHeaders []string
	}{
		{
			name:         "RateLimit-Reset",
			firstHeaders: []string{"RateLimit-Remaining", "10", "RateLimit-Reset", "60"},
			staleHeaders: []string{"RateLimit-Remaining", "9", "RateLimit-Reset", "60"},
		},
		{
			name:         "X-RateLimit-Reset-After",
			firstHeaders: []string{"X-RateLimit-Remaining", "10", "X-RateLimit-Reset-After", "60"},
			staleHeaders: []string{"X-RateLimit-Remaining", "9", "X-RateLimit-Reset-After", "60"},
		},
		{
			name:         "structured t=",
			firstHeaders: []string{"RateLimit", `"default";r=10;t=60`},
			staleHeaders: []string{"RateLimit", `"default";r=9;t=60`},
		},
		{
			name:         "draft-03 reset=",
			firstHeaders: []string{"RateLimit", "limit=100, remaining=10, reset=60"},
			staleHeaders: []string{"RateLimit", "limit=100, remaining=9, reset=60"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			for _, delay := range []time.Duration{1500 * time.Millisecond, 3 * time.Second, 5 * time.Second} {
				t.Run(delay.String(), func(t *testing.T) {
					l, clk, _ := newTestLimiter(WithMaxWait(0))
					req := getReq(t, hostA)
					l.Update(req, rateLimited(200, tc.firstHeaders...))
					require.Equal(t, 8, admitN(t, l, hostA, 8), "Waits passed of the first 8")
					clk.advance(delay)
					l.Update(req, rateLimited(200, tc.staleHeaders...))
					require.Equal(t, 2, admitN(t, l, hostA, 100), "a late report handed back spent units")
				})
			}
		})
	}
}

func TestHeaderRateLimiterNewWindowAfterReset(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "10"))
	clk.advance(11 * time.Second)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))
	require.Equal(t, 3, admitN(t, l, hostA, 100), "new window after the reset")

	l, clk, _ = newTestLimiter(WithMaxWait(0))
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "0", "RateLimit-Reset", "10"))
	clk.advance(5 * time.Second)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "65"))
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited,
		"a later-resetting report reopened an exhausted window early")
}

func TestHeaderRateLimiterCapsWindows(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)

	reports := []struct {
		remaining string
		reset     time.Duration
	}{
		{"5", time.Minute}, {"0", 2 * time.Minute}, {"7", 4 * time.Minute},
		{"3", 8 * time.Minute}, {"9", 16 * time.Minute}, {"4", 32 * time.Minute},
	}
	for _, r := range reports {
		l.Update(req, rateLimited(200, "X-RateLimit-Remaining", r.remaining, "X-RateLimit-Reset", epochAt(clk, r.reset)))
	}

	l.mu.Lock()
	windows := slices.Clone(l.hosts[hostKey(req.URL)].windows)
	l.mu.Unlock()
	require.LessOrEqual(t, len(windows), maxWindows, "windows tracked")
	require.True(t, slices.ContainsFunc(windows, func(w quota) bool { return w.remaining == 0 }),
		"windows %+v: the exhausted window was evicted", windows)
	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "want an error from the exhausted 2m window")
}

func TestHeaderRateLimiterConcurrentAcrossWindows(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "5", "X-RateLimit-Reset", epochAt(clk, time.Hour)))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "3", "X-RateLimit-Reset", epochAt(clk, time.Minute)))

	var (
		wg              sync.WaitGroup
		passed, limited atomic.Int32
	)

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			switch err := l.Wait(context.Background(), req); {
			case err == nil:
				passed.Add(1)
			case errors.Is(err, ErrRateLimited):
				limited.Add(1)
			}
		}()
	}

	wg.Wait()
	require.Equal(t, int32(3), passed.Load(), "passed")
	require.Equal(t, int32(5), limited.Load(), "limited")
	clk.advance(61 * time.Second)
	require.Equal(t, 2, admitN(t, l, hostA, 100), "after the 1m window reset: want the hour window's last 2")
}

func TestHeaderRateLimiterMergedExhaustedReportKeepsLaterReset(t *testing.T) {
	l, clk, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "5", "RateLimit-Reset", "60"))
	clk.advance(3 * time.Second)
	l.Update(req, rateLimited(429, "RateLimit-Remaining", "0", "RateLimit-Reset", "60"))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{time.Minute}, *slept, "want one 60s wait for the exhausted report's own reset")
}

func TestHeaderRateLimiterForgetsEndedPauses(t *testing.T) {
	l, clk, _ := newTestLimiter()
	for i := range 200 {
		l.Update(getReq(t, fmt.Sprintf("http://h%d.test", i)), rateLimited(429, "Retry-After", "1"))
	}

	clk.advance(2 * time.Second)

	for i := range 200 {
		l.Update(getReq(t, fmt.Sprintf("http://new%d.test", i)), rateLimited(429, "Retry-After", "60"))
	}

	l.mu.Lock()
	n := len(l.hosts)
	l.mu.Unlock()
	require.LessOrEqual(t, n, 250, "hosts whose pause ended are never forgotten")
}

func TestHeaderRateLimiterReportMatchesNearestWindow(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "4999", "X-RateLimit-Reset", epochAt(clk, time.Hour)))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "10", "X-RateLimit-Reset", epochAt(clk, time.Minute)))
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "2", "RateLimit-Reset", "3597"))
	require.Equal(t, 2, admitN(t, l, hostA, 100), "want core lowered to 2")
	l.mu.Lock()
	windows := len(l.hosts[hostKey(req.URL)].windows)
	l.mu.Unlock()
	require.Equal(t, 2, windows, "windows tracked")
}

func TestHeaderRateLimiterReportPrefersNearestOfTwoMatches(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "50", "X-RateLimit-Reset", epochAt(clk, 3600*time.Second)))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "40", "X-RateLimit-Reset", epochAt(clk, 4100*time.Second)))
	l.Update(req, rateLimited(200, "X-RateLimit-Remaining", "2", "X-RateLimit-Reset", epochAt(clk, 3900*time.Second)))
	l.mu.Lock()
	windows := slices.Clone(l.hosts[hostKey(req.URL)].windows)
	l.mu.Unlock()

	got := make([]int64, len(windows))
	for i, w := range windows {
		got[i] = w.remaining
	}

	require.Equal(t, []int64{50, 2}, got, "remaining per window; the report lowers the nearer 4100s window")
}

func TestHeaderRateLimiterSlidingWindow(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	refused := 0

	for range 600 {
		if err := l.Wait(context.Background(), req); err != nil {
			refused++
		} else {
			l.Update(req, rateLimited(200, "RateLimit-Remaining", "50", "RateLimit-Reset", "60"))
		}

		clk.advance(time.Second)
	}

	require.Equal(t, 0, refused, "Waits of 600 refused although every response reported 50 units left")
}

func TestHeaderRateLimiterSlidingWindowAfterIdleGaps(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	refused := 0

	for range 20 {
		for range 30 {
			if err := l.Wait(context.Background(), req); err != nil {
				refused++
			} else {
				l.Update(req, rateLimited(200, "RateLimit-Remaining", "50", "RateLimit-Reset", "60"))
			}

			clk.advance(100 * time.Millisecond)
		}

		clk.advance(15 * time.Second)
	}

	require.Equal(t, 0, refused, "Waits of 600 refused although every response reported 50 units left")
	l.mu.Lock()
	windows := len(l.hosts[hostKey(req.URL)].windows)
	l.mu.Unlock()
	require.Equal(t, 1, windows, "windows tracked for one sliding window")
}

func TestHeaderRateLimiterSlidingWindowCountsInFlight(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "10", "RateLimit-Reset", "60"))
	require.Equal(t, 4, admitN(t, l, hostA, 4), "Waits passed of 4")
	clk.advance(2 * time.Second)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "9", "RateLimit-Reset", "60"))
	require.Equal(t, 6, admitN(t, l, hostA, 100), "want 9 reported, 3 in flight")
}

func TestHeaderRateLimiterCachedReportDoesNotRaise(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))

	for range 3 {
		require.NoError(t, l.Wait(context.Background(), req))
		clk.advance(time.Second)

		cached := rateLimited(200, "RateLimit-Remaining", "50", "RateLimit-Reset", "60", HeaderXCache, "HIT")
		markCacheServed(cached, CacheStatusHit)
		l.Update(req, cached)
	}

	require.ErrorIs(t, l.Wait(context.Background(), req), ErrRateLimited, "cached headers handed back units")
}

func TestHeaderRateLimiterRedirectAnswersOrigin(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))
	require.Equal(t, 2, admitN(t, l, hostA, 2), "Waits passed of 2")
	hop := getReq(t, "http://b.test")
	hop.Response = &http.Response{StatusCode: http.StatusFound, Request: req}
	l.Update(hop, rateLimited(200))
	clk.advance(time.Second)
	l.Update(req, rateLimited(200, "RateLimit-Remaining", "3", "RateLimit-Reset", "60"))
	require.Equal(t, 3, admitN(t, l, hostA, 100), "the redirected request is no longer in flight")
}

func TestAttemptReportReachedNetwork(t *testing.T) {
	notSent := fmt.Errorf("%w: token", ErrRequestNotSent)
	other := errors.New("connection reset")

	testCases := []struct {
		name                   string
		steps                  func(r *attemptReport)
		nilReport              bool
		err                    error
		expectedReachedNetwork bool
	}{
		{name: "nil report, no error", nilReport: true, expectedReachedNetwork: true},
		{name: "nil report, not sent", nilReport: true, err: notSent, expectedReachedNetwork: false},
		{name: "untouched, no error", steps: func(*attemptReport) {}, expectedReachedNetwork: true},
		{name: "untouched, not sent", steps: func(*attemptReport) {}, err: notSent, expectedReachedNetwork: false},
		{name: "untouched, other error", steps: func(*attemptReport) {}, err: other, expectedReachedNetwork: true},
		{name: "sent", steps: func(r *attemptReport) { r.sent() }, expectedReachedNetwork: true},
		{
			name:                   "sent, then not-sent error below",
			steps:                  func(r *attemptReport) { r.sent() },
			err:                    notSent,
			expectedReachedNetwork: true,
		},
		{name: "fresh hit", steps: func(r *attemptReport) { r.servedOffline() }, expectedReachedNetwork: false},
		{
			name:                   "fresh hit, not sent",
			steps:                  func(r *attemptReport) { r.servedOffline() },
			err:                    notSent,
			expectedReachedNetwork: false,
		},
		{name: "joined", steps: func(r *attemptReport) { r.sent(); r.joined() }, expectedReachedNetwork: false},
		{
			name:                   "joined, then unjoined",
			steps:                  func(r *attemptReport) { r.sent(); r.joined(); r.unjoined() },
			expectedReachedNetwork: true,
		},
		{
			name:                   "stale-while-revalidate, refresh running",
			steps:                  func(r *attemptReport) { r.servedOffline() },
			expectedReachedNetwork: false,
		},
		{
			name:                   "stale-while-revalidate, refresh started",
			steps:                  func(r *attemptReport) { r.refreshStarted(); r.servedOffline() },
			expectedReachedNetwork: true,
		},
		{
			name:                   "stale-if-error",
			steps:                  func(r *attemptReport) { r.sent(); r.servedStale(nil, other) },
			expectedReachedNetwork: true,
		},
		{
			name:                   "redirect, then fresh hit",
			steps:                  func(r *attemptReport) { r.sent(); r.servedOffline() },
			expectedReachedNetwork: true,
		},
		{
			name:                   "joined redirect, then fresh hit",
			steps:                  func(r *attemptReport) { r.sent(); r.joined(); r.servedOffline() },
			expectedReachedNetwork: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var r *attemptReport
			if !tc.nilReport {
				r = &attemptReport{}
				tc.steps(r)
			}

			assert.Equal(t, tc.expectedReachedNetwork, r.reachedNetwork(tc.err), "reachedNetwork(%v)", tc.err)
		})
	}
}

func TestAttemptReportRefreshStartedIsNotSentToBreaker(t *testing.T) {
	r := &attemptReport{}
	r.refreshStarted()
	r.servedOffline()
	_, berr, _ := r.breakerOutcome(nil, nil)
	assert.ErrorIs(t, berr, ErrRequestNotSent)
}

func TestReservationRefundRestoresChargedWindows(t *testing.T) {
	l, _, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	reportTo(l, hostA, 5, 10*time.Second)
	reportTo(l, hostA, 7, time.Hour)
	res := mustReserve(t, l, req)
	wantLimiterState(t, l, hostA, []int64{4, 6}, 1)
	reportTo(l, hostA, 9, 10*time.Minute)
	res.settle(req, nil, false)
	wantLimiterState(t, l, hostA, []int64{5, 7, 9}, 0)
}

func TestReservationRefundSkipsWindowLoweredSince(t *testing.T) {
	l, _, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	reportTo(l, hostA, 5, 10*time.Second)
	reportTo(l, hostA, 7, time.Hour)
	res := mustReserve(t, l, req)
	reportTo(l, hostA, 2, 10*time.Second)
	res.settle(req, nil, false)
	wantLimiterState(t, l, hostA, []int64{2, 7}, 0)
}

func TestReservationRefundAfterSlidingRaise(t *testing.T) {
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	reportTo(l, hostA, 5, time.Minute)
	res := mustReserve(t, l, req)

	clk.advance(time.Second)
	reportTo(l, hostA, 10, time.Minute)
	wantLimiterState(t, l, hostA, []int64{9}, 1)
	res.settle(req, nil, false)
	wantLimiterState(t, l, hostA, []int64{10}, 0)
}

func TestReservationRefundToGoneWindowIsNoop(t *testing.T) {
	t.Run("pruned", func(t *testing.T) {
		l, clk, _ := newTestLimiter(WithMaxWait(0))
		req := getReq(t, hostA)
		reportTo(l, hostA, 5, 10*time.Second)
		res := mustReserve(t, l, req)

		clk.advance(11 * time.Second)
		reportTo(l, hostA, 3, time.Minute)
		res.settle(req, nil, false)
		wantLimiterState(t, l, hostA, []int64{3}, 0)
	})
	t.Run("evicted", func(t *testing.T) {
		l, _, _ := newTestLimiter(WithMaxWait(0))
		req := getReq(t, hostA)
		reportTo(l, hostA, 100, 10*time.Second)

		res := mustReserve(t, l, req)
		for i, reset := range []time.Duration{100 * time.Second, 1000 * time.Second, 5000 * time.Second, 20000 * time.Second} {
			reportTo(l, hostA, int64(i+1), reset)
		}

		res.settle(req, nil, false)
		wantLimiterState(t, l, hostA, []int64{1, 2, 3, 4}, 0)
	})
	t.Run("host state replaced", func(t *testing.T) {
		l, _, _ := newTestLimiter(WithMaxWait(0))
		req := getReq(t, hostA)
		reportTo(l, hostA, 5, 10*time.Second)
		res := mustReserve(t, l, req)
		l.mu.Lock()
		delete(l.hosts, hostA)
		l.mu.Unlock()
		reportTo(l, hostA, 3, 10*time.Second)
		res.settle(req, nil, false)
		wantLimiterState(t, l, hostA, []int64{3}, 0)
	})
}

func TestReservationUncountedNeverReleases(t *testing.T) {
	testCases := []struct {
		name              string
		sent              bool
		expectedRemaining int64
	}{
		{name: "not sent", sent: false, expectedRemaining: 5},
		{name: "sent", sent: true, expectedRemaining: 4},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			l, _, _ := newTestLimiter(WithMaxWait(0))
			req := getReq(t, hostA)
			first := mustReserve(t, l, req)
			reportTo(l, hostA, 5, time.Hour)
			second := mustReserve(t, l, req)
			wantLimiterState(t, l, hostA, []int64{4}, 1)
			first.settle(req, rateLimited(200), tc.sent)
			wantLimiterState(t, l, hostA, []int64{4}, 1)
			second.settle(req, rateLimited(200), tc.sent)
			wantLimiterState(t, l, hostA, []int64{tc.expectedRemaining}, 0)
		})
	}
}

func TestReservationSettleSentLearnsCached304AsLive(t *testing.T) {
	resp := func() *http.Response {
		r := rateLimited(http.StatusOK, "RateLimit-Remaining", "100", "RateLimit-Reset", "60")
		r.Header.Set("X-Cache", "HIT")
		markCacheServed(r, CacheStatusHit)

		return r
	}
	req := getReq(t, hostA)

	l, clk, _ := newTestLimiter(WithMaxWait(0))
	reportTo(l, hostA, 100, time.Minute)
	res := mustReserve(t, l, req)

	clk.advance(time.Second)
	res.settle(req, resp(), true)
	wantLimiterState(t, l, hostA, []int64{100}, 0)

	u, uclk, _ := newTestLimiter(WithMaxWait(0))
	reportTo(u, hostA, 100, time.Minute)
	require.NoError(t, u.Wait(context.Background(), req))
	uclk.advance(time.Second)
	u.Update(req, resp())
	wantLimiterState(t, u, hostA, []int64{99}, 0)
}

func TestReservationSettlesOnce(t *testing.T) {
	l, _, _ := newTestLimiter(WithMaxWait(0))
	req := getReq(t, hostA)
	reportTo(l, hostA, 5, time.Hour)
	res := mustReserve(t, l, req)
	other := mustReserve(t, l, req)
	res.settle(req, nil, false)
	res.settle(req, nil, false)
	res.settle(req, rateLimited(200, "RateLimit-Remaining", "1", "RateLimit-Reset", "3600"), true)
	wantLimiterState(t, l, hostA, []int64{4}, 1)
	other.settle(req, nil, false)
	wantLimiterState(t, l, hostA, []int64{5}, 0)

	var nilRes *reservation
	nilRes.settle(req, nil, false)
}

func TestReserveRefusedTakesNothing(t *testing.T) {
	testCases := []struct {
		name          string
		options       []RateLimiterOption
		cancelContext bool
		expectedErr   error
	}{
		{name: "context cancelled", cancelContext: true, expectedErr: context.Canceled},
		{name: "beyond MaxWait", options: []RateLimiterOption{WithMaxWait(time.Second)}, expectedErr: ErrRateLimited},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			l, _, _ := newTestLimiter(tc.options...)
			req := getReq(t, hostA)
			reportTo(l, hostA, 0, 10*time.Second)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tc.cancelContext {
				cancel()
			}

			res, err := l.reserve(ctx, req)
			require.ErrorIs(t, err, tc.expectedErr)
			require.Nil(t, res)
			wantLimiterState(t, l, hostA, []int64{0}, 0)
		})
	}
}

func TestRateLimiterHoldIsBounded(t *testing.T) {
	cases := map[string]*http.Response{
		"Retry-After": rateLimited(http.StatusServiceUnavailable, HeaderRetryAfter, "9223372036"),
		"X-RateLimit-Reset epoch": rateLimited(http.StatusOK,
			"X-RateLimit-Remaining", "0", "X-RateLimit-Reset", "999999999999"),
		"RateLimit t": rateLimited(http.StatusOK, HeaderRateLimit, `"p";r=0;t=999999999`),
	}

	for name, resp := range cases {
		t.Run(name, func(t *testing.T) {
			l, clk, _ := newTestLimiter(WithMaxWait(0))
			req, _ := http.NewRequest(http.MethodGet, hostA+"/x", nil)

			l.Update(req, resp)

			_, err := l.reserve(context.Background(), req)
			require.ErrorIs(t, err, ErrRateLimited, "the response limits the host")

			clk.advance(24*time.Hour + time.Second)

			_, err = l.reserve(context.Background(), req)
			require.NoError(t, err, "the host is still limited a day later")
		})
	}
}

func TestRateLimiterWithMaxHold(t *testing.T) {
	cases := map[string]struct {
		opt               RateLimiterOption
		limitedAt, freeAt time.Duration
	}{
		"an hour":  {opt: WithMaxHold(time.Hour), limitedAt: 59 * time.Minute, freeAt: time.Hour + time.Second},
		"no limit": {opt: WithMaxHold(-1), limitedAt: 48 * time.Hour},
		"zero":     {opt: WithMaxHold(0), limitedAt: 23 * time.Hour, freeAt: 24*time.Hour + time.Second},
		"not set":  {opt: func(*HeaderRateLimiter) {}, limitedAt: 23 * time.Hour, freeAt: 24*time.Hour + time.Second},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			l, clk, _ := newTestLimiter(WithMaxWait(0), tc.opt)
			req, _ := http.NewRequest(http.MethodGet, hostA+"/x", nil)
			start := clk.now()

			l.Update(req, rateLimited(http.StatusServiceUnavailable, HeaderRetryAfter, "9223372036"))

			clk.advance(tc.limitedAt)

			_, err := l.reserve(context.Background(), req)
			require.ErrorIs(t, err, ErrRateLimited, "still held %v after the response", tc.limitedAt)

			if tc.freeAt == 0 {
				return
			}

			clk.advance(start.Add(tc.freeAt).Sub(clk.now()))

			_, err = l.reserve(context.Background(), req)
			require.NoError(t, err, "released %v after the response", tc.freeAt)
		})
	}
}

var _ RateLimiter = (*HeaderRateLimiter)(nil)

//nolint:unparam // The URL is a parameter so call sites name the host they admit to.
func admitN(t *testing.T, l *HeaderRateLimiter, rawURL string, limit int) int {
	t.Helper()

	req := getReq(t, rawURL)
	for n := 0; n < limit; n++ {
		if err := l.Wait(context.Background(), req); err != nil {
			require.ErrorIs(t, err, ErrRateLimited, "Wait %d", n)
			return n
		}
	}

	return limit
}

func epochAt(clk *fakeClock, d time.Duration) string {
	return strconv.FormatInt(clk.now().Add(d).Unix(), 10)
}

func limiterState(l *HeaderRateLimiter, host string) (remaining []int64, inFlight int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	h := l.hosts[host]
	if h == nil {
		return nil, 0
	}

	for _, w := range h.windows {
		remaining = append(remaining, w.remaining)
	}

	return remaining, h.inFlight
}

func mustReserve(t *testing.T, l *HeaderRateLimiter, req *http.Request) *reservation {
	t.Helper()

	res, err := l.reserve(context.Background(), req)
	require.NoError(t, err, "reserve")

	return res
}

func newTestLimiter(opts ...RateLimiterOption) (*HeaderRateLimiter, *fakeClock, *[]time.Duration) {
	clk := newFakeClock()

	var slept []time.Duration

	l := NewHeaderRateLimiter(opts...)
	l.now = clk.now
	l.jitter = nil
	l.sleep = func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		slept = append(slept, d)
		clk.advance(d)

		return nil
	}

	return l, clk, &slept
}

func rateLimited(status int, kv ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}

	return &http.Response{StatusCode: status, Header: h}
}

func reportTo(l *HeaderRateLimiter, host string, rem int64, resetIn time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()

	h := l.hosts[host]
	if h == nil {
		h = &hostLimit{}
		l.hosts[host] = h
	}

	h.prune(now)
	h.report(now, rateReport{remaining: rem, reset: now.Add(resetIn)}, false)
}

//nolint:unparam // The host is a parameter so call sites name the host they assert on.
func wantLimiterState(t *testing.T, l *HeaderRateLimiter, host string, remaining []int64, inFlight int64) {
	t.Helper()

	gotRem, gotIn := limiterState(l, host)
	require.Equal(t, remaining, gotRem, "windows")
	require.Equal(t, inFlight, gotIn, "inFlight")
}
