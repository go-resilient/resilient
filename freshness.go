package resilient

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

func deltaSeconds(n int64) time.Duration {
	return time.Duration(min(n, maxDeltaSeconds)) * time.Second
}

// parseDeltaSeconds parses delta-seconds (RFC 9111 §1.2.2): digits only, saturating at 2^31 however large.
func parseDeltaSeconds(s string) (time.Duration, bool) {
	if s == "" || strings.TrimLeft(s, "0123456789") != "" {
		return 0, false
	}

	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil { // only digits, so too large for an int64.
		n = maxDeltaSeconds
	}

	return deltaSeconds(n), true
}

type cacheControl map[string]string

func parseCacheControl(h http.Header) cacheControl {
	cc := cacheControl{}

	for _, line := range h.Values(HeaderCacheControl) {
		for _, d := range splitDirectives(line) {
			name, value, hasValue := strings.Cut(strings.TrimSpace(d), "=")

			name = strings.ToLower(strings.TrimSpace(name))
			if _, dup := cc[name]; name != "" && !dup { // of duplicates the first counts (RFC 9111 §4.2.1).
				value = unquote(strings.TrimSpace(value))
				if hasValue && value == "" {
					value = emptyDirectiveValue
				}

				cc[name] = value
			}
		}
	}

	return cc
}

// splitDirectives splits a Cache-Control field line at the commas outside quoted strings (RFC 9110 §5.6.4), so that a
// comma in a value such as no-cache="Set-Cookie, X-Foo" doesn't start a directive. An unterminated quoted string runs to
// the end of the line.
func splitDirectives(line string) []string {
	var (
		parts           []string
		start           int
		quoted, escaped bool
	)

	for i := range len(line) {
		switch c := line[i]; {
		case escaped:
			escaped = false
		case quoted && c == '\\':
			escaped = true
		case c == '"':
			quoted = !quoted
		case c == ',' && !quoted:
			parts = append(parts, line[start:i])
			start = i + 1
		}
	}

	return append(parts, line[start:])
}

// unquote returns v's content if it is a quoted string, with its quoted pairs (\x) unescaped, and v otherwise. An
// unterminated quoted string runs to the end of v.
func unquote(v string) string {
	if !strings.HasPrefix(v, `"`) {
		return v
	}

	var b strings.Builder

	for i := 1; i < len(v); i++ {
		switch c := v[i]; {
		case c == '\\' && i+1 < len(v):
			i++
			b.WriteByte(v[i])
		case c == '"':
			return b.String()
		default:
			b.WriteByte(c)
		}
	}

	return b.String()
}

func requestCacheControl(h http.Header) cacheControl {
	cc := parseCacheControl(h)
	if len(h.Values(HeaderCacheControl)) == 0 {
		for _, p := range h.Values(HeaderPragma) {
			if strings.Contains(strings.ToLower(p), "no-cache") {
				cc["no-cache"] = ""
			}
		}
	}

	return cc
}

func (cc cacheControl) has(name string) bool {
	_, ok := cc[name]
	return ok
}

// seconds returns the directive's delta-seconds value; false if it is absent or invalid.
func (cc cacheControl) seconds(name string) (time.Duration, bool) {
	return parseDeltaSeconds(cc[name])
}

// responseDate returns e's Date, or, if it has none that parses, when it was stored.
func responseDate(e *CachedResponse) time.Time {
	if d, err := http.ParseTime(e.Header.Get(HeaderDate)); err == nil {
		return d
	}

	return e.StoredAt
}

func currentAge(e *CachedResponse, now time.Time) time.Duration {
	responseTime := e.StoredAt
	apparent := max(responseTime.Sub(responseDate(e)), 0)
	age, _ := parseDeltaSeconds(strings.TrimSpace(e.Header.Get(HeaderAge)))

	var delay time.Duration
	if !e.RequestTime.IsZero() {
		delay = max(responseTime.Sub(e.RequestTime), 0)
	}

	return max(apparent, age+delay) + max(now.Sub(responseTime), 0)
}

func freshnessLifetime(e *CachedResponse) time.Duration {
	cc := parseCacheControl(e.Header)
	if cc.has("no-cache") {
		return 0
	}

	if cc.has("max-age") {
		// An invalid value (negative, not a number) makes the response stale (RFC 9111 §4.2.1); Expires doesn't apply.
		d, _ := cc.seconds("max-age")
		return d
	}

	exp := e.Header.Get(HeaderExpires)
	if exp == "" {
		return 0
	}

	expires, err := http.ParseTime(exp)
	if err != nil {
		return 0
	}

	return max(expires.Sub(responseDate(e)), 0)
}

// explicitExpiry reports whether a response with header h has an explicit expiration time (RFC 9111 §4.2.1): max-age,
// s-maxage or Expires, valid or not, since an invalid one means already expired (§4.2.1, §5.3). s-maxage is for shared
// caches, but a response that has one was given an expiry by its origin all the same, so it gets no heuristic.
func explicitExpiry(h http.Header) bool {
	cc := parseCacheControl(h)
	return cc.has("max-age") || cc.has("s-maxage") || len(h.Values(HeaderExpires)) > 0
}

// heuristicallyCacheable reports whether code is heuristically cacheable (RFC 9110 §15.1), less 206, which the cache
// never stores.
func heuristicallyCacheable(code int) bool {
	switch code {
	case http.StatusOK, http.StatusNonAuthoritativeInfo, http.StatusNoContent, http.StatusMultipleChoices,
		http.StatusMovedPermanently, http.StatusPermanentRedirect, http.StatusNotFound, http.StatusMethodNotAllowed,
		http.StatusGone, http.StatusRequestURITooLong, http.StatusNotImplemented:
		return true
	}

	return false
}

// lifetime returns e's freshness lifetime: its explicit one (see freshnessLifetime), or, when it has none, the one h
// assigns it; 0 once a HEAD marked it stale (see CachedResponse.MarkedStale).
func lifetime(e *CachedResponse, h heuristic) time.Duration {
	if e.MarkedStale {
		return 0
	}

	if explicitExpiry(e.Header) {
		return freshnessLifetime(e)
	}

	return h.lifetime(e)
}

// lifetime returns the heuristic freshness lifetime (RFC 9111 §4.2.2) of e, which has no explicit expiration time:
// h.fraction of the time between its Last-Modified and its Date, at most h.max, for a heuristically cacheable status or
// a response marked public, and without no-cache. It is 0 when h is the zero heuristic (WithHeuristicFreshness not
// given), or e has no Last-Modified, or one after its Date.
func (h heuristic) lifetime(e *CachedResponse) time.Duration {
	cc := parseCacheControl(e.Header)
	if h.fraction <= 0 || cc.has("no-cache") || !heuristicallyCacheable(e.StatusCode) && !cc.has("public") {
		return 0
	}

	lm, err := http.ParseTime(e.Header.Get(HeaderLastModified))
	if err != nil {
		return 0
	}

	return min(max(time.Duration(float64(responseDate(e).Sub(lm))*h.fraction), 0), h.max)
}

// evaluate returns e's freshness for a request whose Cache-Control is reqCC, at now, with the heuristic h for an entry
// without an explicit expiration time.
//
//nolint:gocyclo
func evaluate(e *CachedResponse, reqCC cacheControl, now time.Time, h heuristic) freshness {
	cc := parseCacheControl(e.Header)
	f := freshness{age: currentAge(e, now), lifetime: lifetime(e, h), status: e.StatusCode}
	f.staleness = f.age - f.lifetime
	f.fresh = f.age < f.lifetime && !reqCC.has("no-cache")

	maxAge, hasMaxAge := reqCC.seconds("max-age")
	if hasMaxAge && f.age > maxAge {
		f.fresh = false
	}
	// min-fresh: it must stay fresh at least that much longer.
	if minFresh, ok := reqCC.seconds("min-fresh"); ok && f.lifetime-f.age <= minFresh {
		f.fresh = false
	}

	f.mustRevalidate = cc.has("must-revalidate") || cc.has("no-cache")
	// max-stale (RFC 9111 §5.2.1.2) accepts a stale entry: of any staleness, or stale by no more than its value (an
	// invalid one accepts none). Never one whose response forbids serving it stale (§4.2.4), nor for a request that
	// asks for validation (no-cache) or for a fresh entry (min-fresh), and request max-age still bounds the age.
	if v, ok := reqCC["max-stale"]; ok && f.age >= f.lifetime && !f.mustRevalidate && !reqCC.has("no-cache") &&
		!reqCC.has("min-fresh") && (!hasMaxAge || f.age <= maxAge) {
		bound, valid := parseDeltaSeconds(v)
		f.maxStale = v == "" || valid && f.staleness <= bound
	}

	f.sie, f.hasSIE = cc.seconds("stale-if-error")
	f.swr, f.hasSWR = cc.seconds("stale-while-revalidate")

	return f
}
