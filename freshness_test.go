package resilient

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseCacheControl(t *testing.T) {
	cc := parseCacheControl(http.Header{"Cache-Control": {`max-age=60, No-Cache, private`, ` stale-if-error="30" ,must-revalidate`}})
	for _, name := range []string{"max-age", "no-cache", "private", "stale-if-error", "must-revalidate"} {
		assert.True(t, cc.has(name), "missing %s in %v", name, cc)
	}

	d, ok := cc.seconds("max-age")
	assert.True(t, ok, "max-age")
	assert.Equal(t, time.Minute, d, "max-age")
	d, ok = cc.seconds("stale-if-error")
	assert.True(t, ok, "stale-if-error")
	assert.Equal(t, 30*time.Second, d, "stale-if-error")

	_, ok = cc.seconds("no-cache")
	assert.False(t, ok, "valueless directive has seconds")

	d, _ = (cacheControl{"max-age": "99999999999999"}).seconds("max-age")
	assert.Equal(t, time.Duration(maxDeltaSeconds)*time.Second, d, "huge max-age, want clamped to 2^31s")
}

func TestCacheControlSecondsRejectsInvalid(t *testing.T) {
	testCases := []struct {
		name  string
		value string
	}{
		{name: "text", value: "abc"},
		{name: "negative", value: "-1"},
		{name: "empty", value: ""},
		{name: "fractional", value: "1.5"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, ok := (cacheControl{"max-age": tc.value}).seconds("max-age")
			assert.False(t, ok, "max-age=%q accepted", tc.value)
		})
	}
}

func TestRequestCacheControlPragma(t *testing.T) {
	testCases := []struct {
		name            string
		header          http.Header
		expectedNoCache bool
	}{
		{
			name:            "Pragma without Cache-Control means no-cache",
			header:          http.Header{"Pragma": {"no-cache"}},
			expectedNoCache: true,
		},
		{
			name:            "Pragma ignored when Cache-Control is present",
			header:          http.Header{"Pragma": {"no-cache"}, "Cache-Control": {"max-age=5"}},
			expectedNoCache: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedNoCache, requestCacheControl(tc.header).has("no-cache"))
		})
	}
}

func TestCurrentAge(t *testing.T) {
	stored := time.Unix(1_700_000_000, 0)

	testCases := []struct {
		name        string
		entry       *CachedResponse
		now         time.Time
		expectedAge time.Duration
	}{
		{
			name: "Date, Age and response delay",
			entry: &CachedResponse{
				StoredAt:    stored,
				RequestTime: stored.Add(-2 * time.Second),
				Header: http.Header{
					"Date": {stored.Add(-5 * time.Second).UTC().Format(http.TimeFormat)},
					"Age":  {"10"},
				},
			},
			now:         stored.Add(3 * time.Second),
			expectedAge: 15 * time.Second,
		},
		{
			name:        "bare",
			entry:       &CachedResponse{StoredAt: stored, Header: http.Header{}},
			now:         stored.Add(7 * time.Second),
			expectedAge: 7 * time.Second,
		},
		{
			name: "future Date has no negative apparent age",
			entry: &CachedResponse{
				StoredAt: stored,
				Header:   http.Header{"Date": {stored.Add(time.Hour).UTC().Format(http.TimeFormat)}},
			},
			now:         stored,
			expectedAge: 0,
		},
		{
			name: "past Date gives apparent age",
			entry: &CachedResponse{
				StoredAt: stored,
				Header:   http.Header{"Date": {stored.Add(-time.Hour).UTC().Format(http.TimeFormat)}},
			},
			now:         stored,
			expectedAge: time.Hour,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedAge, currentAge(tc.entry, tc.now))
		})
	}
}

func TestFreshnessLifetime(t *testing.T) {
	date := time.Unix(1_700_000_000, 0).UTC()
	d := date.Format(http.TimeFormat)
	at := func(off time.Duration) string { return date.Add(off).Format(http.TimeFormat) }

	testCases := []struct {
		name             string
		header           http.Header
		expectedLifetime time.Duration
	}{
		{
			name:             "max-age wins over Expires",
			header:           http.Header{"Cache-Control": {"max-age=60"}, "Date": {d}, "Expires": {at(time.Hour)}},
			expectedLifetime: time.Minute,
		},
		{
			name:             "Expires minus Date",
			header:           http.Header{"Date": {d}, "Expires": {at(90 * time.Second)}},
			expectedLifetime: 90 * time.Second,
		},
		{
			name:             "invalid Expires",
			header:           http.Header{"Date": {d}, "Expires": {"0"}},
			expectedLifetime: 0,
		},
		{
			name:             "Expires before Date",
			header:           http.Header{"Date": {d}, "Expires": {at(-time.Minute)}},
			expectedLifetime: 0,
		},
		{
			name:             "no-cache forces zero",
			header:           http.Header{"Cache-Control": {"no-cache, max-age=60"}},
			expectedLifetime: 0,
		},
		{
			name:             "nothing explicit",
			header:           http.Header{"Date": {d}, "Last-Modified": {at(-24 * time.Hour)}},
			expectedLifetime: 0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			e := &CachedResponse{Header: tc.header, StoredAt: date}
			assert.Equal(t, tc.expectedLifetime, freshnessLifetime(e))
		})
	}
}

func TestEvaluate(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	e := &CachedResponse{StoredAt: t0, RequestTime: t0, Header: http.Header{
		"Cache-Control": {"max-age=60, stale-if-error=5, stale-while-revalidate=7"},
	}}
	now := t0.Add(30 * time.Second)
	f := evaluate(e, cacheControl{}, now, heuristic{})
	require.True(t, f.fresh, "evaluate = %+v", f)
	require.Equal(t, 30*time.Second, f.age, "evaluate = %+v", f)
	require.Equal(t, time.Minute, f.lifetime, "evaluate = %+v", f)
	require.Equal(t, -30*time.Second, f.staleness, "evaluate = %+v", f)
	require.True(t, f.hasSIE, "stale directives = %+v", f)
	require.Equal(t, 5*time.Second, f.sie, "stale directives = %+v", f)
	require.True(t, f.hasSWR, "stale directives = %+v", f)
	require.Equal(t, 7*time.Second, f.swr, "stale directives = %+v", f)
	require.False(t, f.mustRevalidate, "stale directives = %+v", f)

	mr := &CachedResponse{StoredAt: t0, Header: http.Header{"Cache-Control": {"max-age=60, must-revalidate"}}}
	assert.True(t, evaluate(mr, cacheControl{}, now, heuristic{}).mustRevalidate, "must-revalidate not reported")

	nc := &CachedResponse{StoredAt: t0, Header: http.Header{"Cache-Control": {"no-cache"}}}
	f = evaluate(nc, cacheControl{}, t0, heuristic{})
	assert.False(t, f.fresh, "no-cache response: %+v", f)
	assert.True(t, f.mustRevalidate, "no-cache response: %+v", f)
}

func TestEvaluateFreshness(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	e := &CachedResponse{StoredAt: t0, RequestTime: t0, Header: http.Header{
		"Cache-Control": {"max-age=60, stale-if-error=5, stale-while-revalidate=7"},
	}}

	testCases := []struct {
		name          string
		request       cacheControl
		now           time.Time
		expectedFresh bool
	}{
		{name: "request no-cache", request: cacheControl{"no-cache": ""}, now: t0.Add(30 * time.Second), expectedFresh: false},
		{name: "request max-age below the age", request: cacheControl{"max-age": "10"}, now: t0.Add(30 * time.Second), expectedFresh: false},
		{name: "request max-age above the age", request: cacheControl{"max-age": "40"}, now: t0.Add(30 * time.Second), expectedFresh: true},
		{name: "past its lifetime", request: cacheControl{}, now: t0.Add(61 * time.Second), expectedFresh: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedFresh, evaluate(e, tc.request, tc.now, heuristic{}).fresh)
		})
	}
}
