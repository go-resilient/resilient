package resilient

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExponentialBackoff(t *testing.T) {
	testCases := []struct {
		name         string
		attempt      int
		expectedWait time.Duration
	}{
		{name: "attempt 0", attempt: 0, expectedWait: time.Second},
		{name: "attempt 1", attempt: 1, expectedWait: 2 * time.Second},
		{name: "attempt 2", attempt: 2, expectedWait: 4 * time.Second},
		{name: "attempt 3", attempt: 3, expectedWait: 8 * time.Second},
		{name: "attempt 4 capped", attempt: 4, expectedWait: 10 * time.Second},
		{name: "attempt 5 capped", attempt: 5, expectedWait: 10 * time.Second},
		{name: "attempt 1000 capped", attempt: 1000, expectedWait: 10 * time.Second},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedWait, ExponentialBackoff(time.Second, 10*time.Second, tc.attempt, nil))
		})
	}
}

func TestRetryAfterParsing(t *testing.T) {
	const min, max = time.Second, 10 * time.Second

	fallback := ExponentialBackoff(min, max, 0, nil)

	testCases := []struct {
		name         string
		response     *http.Response
		expectedWait time.Duration
	}{
		{name: "429 seconds", response: respWith(429, "7"), expectedWait: 7 * time.Second},
		{name: "503 seconds", response: respWith(503, "3"), expectedWait: 3 * time.Second},
		{name: "not capped by max", response: respWith(429, "60"), expectedWait: 60 * time.Second},
		{name: "500 ignores header", response: respWith(500, "7"), expectedWait: fallback},
		{name: "garbage", response: respWith(429, "soon"), expectedWait: fallback},
		{name: "negative", response: respWith(429, "-5"), expectedWait: fallback},
		{name: "overflow", response: respWith(429, "999999999999999999"), expectedWait: fallback},
		{
			name:         "past date",
			response:     respWith(429, time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat)),
			expectedWait: fallback,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedWait, ExponentialBackoff(min, max, 0, tc.response))
		})
	}

	t.Run("future date", func(t *testing.T) {
		future := respWith(503, time.Now().Add(30*time.Second).UTC().Format(http.TimeFormat))
		got := ExponentialBackoff(min, max, 0, future)
		assert.GreaterOrEqual(t, got, 28*time.Second)
		assert.LessOrEqual(t, got, 30*time.Second)
	})
}

func TestLinearJitterBackoff(t *testing.T) {
	const min, max = 100 * time.Millisecond, 200 * time.Millisecond
	for range 100 {
		got := LinearJitterBackoff(min, max, 2, nil)
		require.GreaterOrEqual(t, got, 3*min)
		require.Less(t, got, 3*max)
	}

	assert.Equal(t, 3*max, LinearJitterBackoff(max, max, 2, nil), "min==max")
	assert.Equal(t, 4*time.Second, LinearJitterBackoff(min, max, 0, respWith(429, "4")), "Retry-After")
}

func TestDefaultBackoffJitter(t *testing.T) {
	const min, max = 100 * time.Millisecond, 2 * time.Second

	testCases := []struct {
		name            string
		attempt         int
		expectedMaxWait time.Duration
	}{
		{name: "attempt 0", attempt: 0, expectedMaxWait: 200 * time.Millisecond},
		{name: "attempt 1", attempt: 1, expectedMaxWait: 400 * time.Millisecond},
		{name: "attempt 2", attempt: 2, expectedMaxWait: 800 * time.Millisecond},
		{name: "attempt 3", attempt: 3, expectedMaxWait: 1600 * time.Millisecond},
		{name: "attempt 4 capped", attempt: 4, expectedMaxWait: 2000 * time.Millisecond},
		{name: "attempt 5 capped", attempt: 5, expectedMaxWait: 2000 * time.Millisecond},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			seen := map[time.Duration]bool{}

			for range 200 {
				got := DefaultBackoff(min, max, tc.attempt, nil)
				require.GreaterOrEqual(t, got, min)
				require.LessOrEqual(t, got, tc.expectedMaxWait)
				seen[got] = true
			}

			assert.GreaterOrEqual(t, len(seen), 2, "no jitter: every wait was the same")
		})
	}

	assert.Equal(t, time.Second, DefaultBackoff(time.Second, time.Second, 3, nil), "min==max")
	assert.Equal(t, time.Duration(0), DefaultBackoff(0, 0, 3, nil), "zero waits")
	assert.Equal(t, 7*time.Second, DefaultBackoff(min, max, 0, respWith(429, "7")), "Retry-After")
}

func TestBackoffRetryAfterIsLowerBound(t *testing.T) {
	const min, max = 100 * time.Millisecond, 2 * time.Second

	cases := map[string]struct {
		backoff Backoff
		floor   [4]time.Duration
	}{
		"ExponentialBackoff":  {ExponentialBackoff, [4]time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond}},
		"DefaultBackoff":      {DefaultBackoff, [4]time.Duration{min, min, min, min}},
		"LinearJitterBackoff": {LinearJitterBackoff, [4]time.Duration{min, 2 * min, 3 * min, 4 * min}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			for attempt, floor := range tc.floor {
				for range 50 {
					got := tc.backoff(min, max, attempt, respWith(http.StatusServiceUnavailable, "0"))
					require.GreaterOrEqual(t, got, floor, "attempt %d after Retry-After: 0", attempt)
				}
			}

			assert.Equal(t, 30*time.Second, tc.backoff(min, max, 0, respWith(http.StatusTooManyRequests, "30")),
				"a longer Retry-After")
		})
	}
}

func TestBackoffDoesNotOverflow(t *testing.T) {
	const huge = time.Duration(math.MaxInt64)

	cases := []struct {
		name     string
		min, max time.Duration
		attempt  int
	}{
		{"max is MaxInt64", time.Second, huge, 62},
		{"min 0, max MaxInt64", 0, huge, 70},
		{"high attempt", time.Hour, 2 * time.Hour, 10_000_000},
		{"negative min", -time.Hour, huge, 3},
		{"min and max MaxInt64", huge, huge, 5},
	}

	backoffs := map[string]Backoff{
		"ExponentialBackoff":  ExponentialBackoff,
		"DefaultBackoff":      DefaultBackoff,
		"LinearJitterBackoff": LinearJitterBackoff,
	}

	for name, backoff := range backoffs {
		for _, tc := range cases {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				for range 20 {
					var got time.Duration

					require.NotPanics(t, func() { got = backoff(tc.min, tc.max, tc.attempt, nil) })
					require.GreaterOrEqual(t, got, time.Duration(0))
					require.GreaterOrEqual(t, got, min(max(tc.min, 0), tc.max))
				}
			})
		}
	}
}

func respWith(status int, retryAfter string) *http.Response {
	h := http.Header{}
	if retryAfter != "" {
		h.Set("Retry-After", retryAfter)
	}

	return &http.Response{StatusCode: status, Header: h}
}
