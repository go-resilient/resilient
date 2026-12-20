package resilient

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRateLimitReportsDraft12(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	testCases := []struct {
		name       string
		header     http.Header
		method     string
		retryAfter bool
		expected   []wantReport
	}{
		{
			name:     "available quota and effective window",
			header:   http.Header{"Ratelimit": {`"default";a=50;w=30`}},
			expected: []wantReport{{remaining: 50, resetIn: 30 * time.Second}},
		},
		{
			name:     "exhausted",
			header:   http.Header{"Ratelimit": {`"default";a=0;w=50`}},
			expected: []wantReport{{remaining: 0, resetIn: 50 * time.Second}},
		},
		{
			name:     "token policy name",
			header:   http.Header{"Ratelimit": {`default;a=4;w=6`}},
			expected: []wantReport{{remaining: 4, resetIn: 6 * time.Second}},
		},
		{
			name:     "quoted name with comma and semicolon",
			header:   http.Header{"Ratelimit": {`"per user, v2;beta";a=1;w=5`}},
			expected: []wantReport{{remaining: 1, resetIn: 5 * time.Second}},
		},
		{
			name:     "quoted name with escapes",
			header:   http.Header{"Ratelimit": {`"a\"b\\c";a=2;w=3`}},
			expected: []wantReport{{remaining: 2, resetIn: 3 * time.Second}},
		},
		{
			name:     "most restrictive: both exhausted, longest wait",
			header:   http.Header{"Ratelimit": {`"hour";a=0;w=600, "day";a=0;w=36000`}},
			expected: []wantReport{{remaining: 0, resetIn: 36000 * time.Second}},
		},
		{
			name:     "most restrictive: exhausted beats a longer window with quota",
			header:   http.Header{"Ratelimit": {`"burst";a=0;w=5, "day";a=10;w=36000`}},
			expected: []wantReport{{remaining: 0, resetIn: 5 * time.Second}},
		},
		{
			name:     "most restrictive: fewest units",
			header:   http.Header{"Ratelimit": {`"a";a=7;w=5`, `"b";a=3;w=8`}},
			expected: []wantReport{{remaining: 3, resetIn: 8 * time.Second}},
		},
		{
			name:     "unknown parameters ignored",
			header:   http.Header{"Ratelimit": {`"p";acme-burst=10;a=2;x="y";w=3;z;q=?1`}},
			expected: []wantReport{{remaining: 2, resetIn: 3 * time.Second}},
		},
		{
			name:     "optional whitespace",
			header:   http.Header{"Ratelimit": {`  "a";a=9;w=9 ,	"b";a=8;w=4  `}},
			expected: []wantReport{{remaining: 8, resetIn: 4 * time.Second}},
		},
		{
			name: "window from RateLimit-Policy, identifiers case-insensitive",
			header: http.Header{
				"Ratelimit":        {`"day";a=0`},
				"Ratelimit-Policy": {`"hour";q=1000;w=3600, DAY;q=5000;w=86400`},
			},
			expected: []wantReport{{remaining: 0, resetIn: 86400 * time.Second}},
		},
		{
			name: "effective window wins over policy window",
			header: http.Header{
				"Ratelimit":        {`"fixedwindow";a=99;w=50`},
				"Ratelimit-Policy": {`"fixedwindow";q=100;w=60`},
			},
			expected: []wantReport{{remaining: 99, resetIn: 50 * time.Second}},
		},
		{
			name:   "no window anywhere",
			header: http.Header{"Ratelimit": {`"day";a=0`}, "Ratelimit-Policy": {`"day";q=5000`}},
		},
		{
			name:   "malformed policy item ignored",
			header: http.Header{"Ratelimit": {`"day";a=0`}, "Ratelimit-Policy": {`"day";q=x;w=86400`}},
		},
		{
			name:   "policy without quota ignored",
			header: http.Header{"Ratelimit": {`"day";a=0`}, "Ratelimit-Policy": {`"day";w=86400`}},
		},
		{
			name:   "policy with zero window ignored",
			header: http.Header{"Ratelimit": {`"day";a=0`}, "Ratelimit-Policy": {`"day";q=1;w=0`}},
		},
		{
			name:   "policy with non-string unit ignored",
			header: http.Header{"Ratelimit": {`"day";a=0`}, "Ratelimit-Policy": {`"day";q=1;w=60;qu=requests`}},
		},
		{
			name:     "malformed policy field ignored",
			header:   http.Header{"Ratelimit": {`"day";a=0;w=5`}, "Ratelimit-Policy": {`"day";q=1;w=60,`}},
			expected: []wantReport{{remaining: 0, resetIn: 5 * time.Second}},
		},
		{
			name:     "cost divides the available quota",
			header:   http.Header{"Ratelimit": {`"p";a=10;w=60;c=3`}},
			expected: []wantReport{{remaining: 10, cost: 3, resetIn: time.Minute}},
		},
		{
			name:     "cost larger than the available quota",
			header:   http.Header{"Ratelimit": {`"p";a=2;w=60;c=3`}},
			expected: []wantReport{{remaining: 2, cost: 3, resetIn: time.Minute}},
		},
		{
			name:   "zero cost with quota left does not limit",
			header: http.Header{"Ratelimit": {`"p";a=5;w=60;c=0`}},
		},
		{
			name:     "zero cost with no quota left is exhausted",
			header:   http.Header{"Ratelimit": {`"p";a=0;w=60;c=0`}},
			expected: []wantReport{{remaining: 0, resetIn: time.Minute}},
		},
		{
			name: "explicit requests unit",
			header: http.Header{
				"Ratelimit":        {`"p";a=7;w=60`},
				"Ratelimit-Policy": {`"p";q=10;qu="requests";w=60`},
			},
			expected: []wantReport{{remaining: 7, resetIn: time.Minute}},
		},
		{
			name: "content-bytes with quota left is not a request count",
			header: http.Header{
				"Ratelimit":        {`"bytes";a=5000;w=30`},
				"Ratelimit-Policy": {`"bytes";q=1000000;qu="content-bytes";w=60`},
			},
		},
		{
			name: "content-bytes exhausted",
			header: http.Header{
				"Ratelimit":        {`"bytes";a=0;w=30`},
				"Ratelimit-Policy": {`"bytes";q=1000000;qu="content-bytes";w=60`},
			},
			expected: []wantReport{{remaining: 0, resetIn: 30 * time.Second}},
		},
		{
			name: "content-bytes with cost",
			header: http.Header{
				"Ratelimit":        {`"bytes";a=5000;w=30;c=1000`},
				"Ratelimit-Policy": {`"bytes";q=1000000;qu="content-bytes";w=60`},
			},
			expected: []wantReport{{remaining: 5000, cost: 1000, resetIn: 30 * time.Second}},
		},
		{
			name:     "partition key",
			header:   http.Header{"Ratelimit": {`"api";a=99;w=60;pk=:R0VUH2FsaWNl:`}},
			expected: []wantReport{{remaining: 99, resetIn: time.Minute}},
		},
		{name: "partition key not a byte sequence", header: http.Header{"Ratelimit": {`"api";a=99;w=60;pk=abc`}}},
		{name: "negative available quota", header: http.Header{"Ratelimit": {`"p";a=-1;w=5`}}},
		{name: "decimal available quota", header: http.Header{"Ratelimit": {`"p";a=1.5;w=5`}}},
		{name: "string available quota", header: http.Header{"Ratelimit": {`"p";a="3";w=5`}}},
		{name: "token window", header: http.Header{"Ratelimit": {`"p";a=3;w=x`}}},
		{name: "decimal window", header: http.Header{"Ratelimit": {`"p";a=3;w=1.5`}}},
		{name: "negative cost", header: http.Header{"Ratelimit": {`"p";a=3;w=5;c=-1`}}},
		{name: "zero window", header: http.Header{"Ratelimit": {`"p";a=0;w=0`}}},
		{name: "unterminated string", header: http.Header{"Ratelimit": {`"p;a=1;w=5`}}},
		{name: "trailing comma", header: http.Header{"Ratelimit": {`"p";a=1;w=5,`}}},
		{name: "integer policy name", header: http.Header{"Ratelimit": {`7;a=1;w=5`}}},
		{name: "sixteen digit integer", header: http.Header{"Ratelimit": {`"p";a=1234567890123456;w=5`}}},
		{name: "uppercase parameter key", header: http.Header{"Ratelimit": {`"p";A=1;W=5`}}},
		{
			name:     "malformed item skipped, others kept",
			header:   http.Header{"Ratelimit": {`"bad";a=x;w=5, "good";a=4;w=9`}},
			expected: []wantReport{{remaining: 4, resetIn: 9 * time.Second}},
		},
		{
			name:     "elapsed item does not hide a live one",
			header:   http.Header{"Ratelimit": {`"gone";a=0;w=0, "live";a=4;w=9`}},
			expected: []wantReport{{remaining: 4, resetIn: 9 * time.Second}},
		},
		{
			name:     "inner list member skipped",
			header:   http.Header{"Ratelimit": {`("a" "b");a=1;w=5, "p";a=2;w=3`}},
			expected: []wantReport{{remaining: 2, resetIn: 3 * time.Second}},
		},
		{
			name: "malformed field falls through to legacy fields",
			header: http.Header{
				"Ratelimit": {`"p";a=1;w=5,`}, "Ratelimit-Remaining": {"2"}, "Ratelimit-Reset": {"3"},
			},
			expected: []wantReport{{remaining: 2, resetIn: 3 * time.Second}},
		},
		{
			name:     "huge window does not overflow",
			header:   http.Header{"Ratelimit": {`"p";a=0;w=999999999999999`}},
			expected: []wantReport{{remaining: 0, resetIn: time.Duration(1<<63 - 1)}},
		},
		{
			name: "partition restricted to a method",
			header: http.Header{
				"Ratelimit":           {`"reads";a=0;w=10`},
				"Ratelimit-Partition": {`"reads";user_id;method=GET`},
			},
			method:   http.MethodGet,
			expected: []wantReport{{remaining: 0, resetIn: 10 * time.Second, method: http.MethodGet}},
		},
		{
			name: "partition varying by method takes the request's",
			header: http.Header{
				"Ratelimit":           {`api;a=3;w=10`},
				"Ratelimit-Partition": {`"API";method`},
			},
			method:   http.MethodPost,
			expected: []wantReport{{remaining: 3, resetIn: 10 * time.Second, method: http.MethodPost}},
		},
		{
			name: "partition method value is canonicalised",
			header: http.Header{
				"Ratelimit":           {`"reads";a=0;w=10`},
				"Ratelimit-Partition": {`"reads";method="get"`},
			},
			method:   http.MethodPost,
			expected: []wantReport{{remaining: 0, resetIn: 10 * time.Second, method: http.MethodGet}},
		},
		{
			name: "partition without method applies to every request",
			header: http.Header{
				"Ratelimit":           {`"api";a=3;w=10`},
				"Ratelimit-Partition": {`"api";user_id;client_id`},
			},
			method:   http.MethodPost,
			expected: []wantReport{{remaining: 3, resetIn: 10 * time.Second}},
		},
		{
			name: "one window per method scope",
			header: http.Header{
				"Ratelimit":           {`"reads";a=0;w=10, "writes";a=5;w=60, "all";a=100;w=3600`},
				"Ratelimit-Partition": {`"reads";method=GET, "writes";method=POST`},
			},
			method: http.MethodGet,
			expected: []wantReport{
				{remaining: 0, resetIn: 10 * time.Second, method: http.MethodGet},
				{remaining: 5, resetIn: time.Minute, method: http.MethodPost},
				{remaining: 100, resetIn: time.Hour},
			},
		},
		{
			name:       "Retry-After takes precedence over an exhausted window",
			header:     http.Header{"Ratelimit": {`"default";a=0;w=50`}},
			retryAfter: true,
		},
		{
			name:       "Retry-After keeps a window with quota left",
			header:     http.Header{"Ratelimit": {`"dynamic";a=15;w=40`}, "Ratelimit-Policy": {`"dynamic";q=100;w=60`}},
			retryAfter: true,
			expected:   []wantReport{{remaining: 15, resetIn: 40 * time.Second}},
		},
		{
			name:       "Retry-After takes precedence over an exhausted legacy r and t item",
			header:     http.Header{"Ratelimit": {`"old";r=0;t=50`}},
			retryAfter: true,
		},
		{
			name: "Retry-After: suppressed RateLimit item does not fall back to legacy fields",
			header: http.Header{
				"Ratelimit": {`"default";a=0;w=50`}, "Ratelimit-Remaining": {"0"}, "Ratelimit-Reset": {"50"},
			},
			retryAfter: true,
		},
		{
			name:       "Retry-After takes precedence when the cost exceeds the available quota",
			header:     http.Header{"Ratelimit": {`"p";a=2;w=60;c=3`}},
			retryAfter: true,
		},
		{
			name:     "legacy r and t still parsed",
			header:   http.Header{"Ratelimit": {`"old";r=1;t=4, "new";a=2;w=3`}},
			expected: []wantReport{{remaining: 1, resetIn: 4 * time.Second}},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			method := tc.method
			if method == "" {
				method = http.MethodGet
			}

			reports := rateLimitReports(tc.header, method, now, tc.retryAfter, headerPolicies(tc.header))

			got := make([]wantReport, 0, len(reports))
			for _, r := range reports {
				got = append(got, wantReport{remaining: r.remaining, cost: r.cost, resetIn: r.reset.Sub(now), method: r.method})
			}

			expected := make([]wantReport, 0, len(tc.expected))
			for _, e := range tc.expected {
				e.cost = max(e.cost, 1)
				expected = append(expected, e)
			}

			require.ElementsMatch(t, expected, got)
		})
	}
}

func TestHeaderRateLimiterDraftWaitsForEffectiveWindow(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"default";a=0;w=50`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{50 * time.Second}, *slept)
}

func TestHeaderRateLimiterDraftSpendsAvailableQuota(t *testing.T) {
	l, _, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"day";a=2`, HeaderRateLimitPolicy, `"hour";q=10;w=3600, "day";q=50;w=86400`))

	for range 2 {
		require.NoError(t, l.Wait(context.Background(), req))
	}

	require.Empty(t, *slept)
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{24 * time.Hour}, *slept)
}

func TestHeaderRateLimiterDraftMethodScopedWindow(t *testing.T) {
	l, _, slept := newTestLimiter()
	get := getReq(t, hostA)
	l.Update(get, rateLimited(200,
		HeaderRateLimit, `"reads";a=0;w=10`,
		HeaderRateLimitPartition, `"reads";user_id;method=GET`,
	))

	post, err := http.NewRequest(http.MethodPost, hostA, nil)
	require.NoError(t, err)
	require.NoError(t, l.Wait(context.Background(), post))
	require.Empty(t, *slept, "a GET-only policy must not hold back a POST")

	require.NoError(t, l.Wait(context.Background(), get))
	require.Equal(t, []time.Duration{10 * time.Second}, *slept)
}

func TestHeaderRateLimiterDraftMethodScopedWindowNotCharged(t *testing.T) {
	l, _, _ := newTestLimiter()
	get := getReq(t, hostA)
	l.Update(get, rateLimited(200,
		HeaderRateLimit, `"writes";a=1;w=60`,
		HeaderRateLimitPartition, `"writes";method=POST`,
	))

	for range 3 {
		require.NoError(t, l.Wait(context.Background(), get))
	}

	remaining, _ := limiterState(l, hostA)
	require.Equal(t, []int64{1}, remaining, "GETs must not spend a POST-only window")
}

func TestHeaderRateLimiterDraftRetryAfterTakesPrecedence(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(429, HeaderRetryAfter, "20", HeaderRateLimit, `"default";a=0;w=50`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{20 * time.Second}, *slept)
}

func TestHeaderRateLimiterIgnoresRateLimitTrailer(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	resp := rateLimited(200)
	resp.Trailer = http.Header{"Ratelimit": {`"default";a=0;w=50`}}
	l.Update(req, resp)
	require.NoError(t, l.Wait(context.Background(), req))
	require.Empty(t, *slept)
}

func TestHeaderRateLimiterDraftCostChangeRestoresWindow(t *testing.T) {
	l, _, _ := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"p";a=1000;w=60;c=1`))
	l.Update(req, rateLimited(200, HeaderRateLimit, `"p";a=900;w=60;c=100`))
	l.Update(req, rateLimited(200, HeaderRateLimit, `"p";a=899;w=60;c=1`))
	remaining, _ := limiterState(l, hostA)
	require.Equal(t, []int64{899}, remaining)
}

func TestHeaderRateLimiterDraftChargesCost(t *testing.T) {
	l, _, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"p";a=10;w=60;c=4`))

	for range 2 {
		require.NoError(t, l.Wait(context.Background(), req))
	}

	require.Empty(t, *slept)
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{time.Minute}, *slept)
}

func TestHeaderRateLimiterDraftRetryAfterZeroOrPastTakesPrecedence(t *testing.T) {
	for _, ra := range []string{"0", "Mon, 05 Aug 2019 09:27:05 GMT"} {
		t.Run(ra, func(t *testing.T) {
			l, _, slept := newTestLimiter()
			req := getReq(t, hostA)
			l.Update(req, rateLimited(429, HeaderRetryAfter, ra, HeaderRateLimit, `"default";a=0;w=50`))
			require.NoError(t, l.Wait(context.Background(), req))
			require.Empty(t, *slept)
		})
	}
}

func TestHeaderRateLimiterDraftRetryAfterNotOverriddenByLegacyFields(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(429,
		HeaderRetryAfter, "20",
		HeaderRateLimit, `"default";a=0;w=50`,
		"X-RateLimit-Remaining", "0", "X-RateLimit-Reset-After", "50",
	))
	require.NoError(t, l.Wait(context.Background(), req))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{20 * time.Second}, *slept)
}

func TestHeaderRateLimiterDraftRemembersPolicy(t *testing.T) {
	l, _, slept := newTestLimiter(WithMaxWait(-1))
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"day";a=5`, HeaderRateLimitPolicy, `"day";q=50;w=86400`))
	l.Update(req, rateLimited(200, HeaderRateLimit, `"hour";a=0`, HeaderRateLimitPolicy, `"hour";q=10;w=3600`))
	l.Update(req, rateLimited(200, HeaderRateLimit, `"day";a=0`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{time.Hour}, *slept)

	l.Update(req, rateLimited(200, HeaderRateLimit, `"HOUR";a=0`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{time.Hour, time.Hour}, *slept)
}

func TestHeaderRateLimiterDraftRemembersPolicyUnit(t *testing.T) {
	l, _, _ := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimitPolicy, `"bytes";q=1000000;qu="content-bytes";w=60`))
	l.Update(req, rateLimited(200, HeaderRateLimit, `"bytes";a=5000;w=30`))
	remaining, _ := limiterState(l, hostA)
	require.Empty(t, remaining, "content-bytes left are not a request count")
}

func TestHeaderRateLimiterDraftForgetsPolicy(t *testing.T) {
	l, clk, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(200, HeaderRateLimitPolicy, `"burst";q=10;w=10`))
	clk.advance(2 * time.Minute)
	l.Update(req, rateLimited(200, HeaderRateLimit, `"burst";a=0`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Empty(t, *slept)
}

func TestHeaderRateLimiterDraftOutOfRangeRetryAfterKeepsWindow(t *testing.T) {
	l, _, slept := newTestLimiter()
	req := getReq(t, hostA)
	l.Update(req, rateLimited(429, HeaderRetryAfter, "99999999999999", HeaderRateLimit, `"default";a=0;w=50`))
	require.NoError(t, l.Wait(context.Background(), req))
	require.Equal(t, []time.Duration{50 * time.Second}, *slept)
}

func parseRateLimit(h http.Header, now time.Time) (int64, time.Time, bool) {
	reports := rateLimitReports(h, http.MethodGet, now, false, headerPolicies(h))
	if len(reports) == 0 {
		return 0, time.Time{}, false
	}

	best := reports[0]
	for _, r := range reports[1:] {
		if r.tighter(best) {
			best = r
		}
	}

	return best.remaining, best.reset, true
}

func headerPolicies(h http.Header) map[string]ratePolicy {
	policies, _ := rateLimitPolicies(h)
	return policies
}

type wantReport struct {
	remaining int64
	cost      int64
	resetIn   time.Duration
	method    string
}
