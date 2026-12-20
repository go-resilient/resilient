package resilient

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rateReport is one quota window a response reported.
type rateReport struct {
	// remaining is the quota left, in the policy's quota units.
	remaining int64

	// cost is the quota units a request takes: the "c" parameter, else 1.
	cost int64

	reset time.Time

	// method, if set, is the only request method the window applies to (from RateLimit-Partition); otherwise it
	// applies to every request to the host.
	method string

	// policy is the lower-cased policy identifier, "" for fields without one.
	policy string
}

// requests is how many more requests the window allows.
func (r rateReport) requests() int64 { return r.remaining / max(r.cost, 1) }

// tighter reports whether r holds requests back more than o: fewer requests left, then the later reset. Of two
// exhausted windows, the one needing the longer wait is the tighter.
func (r rateReport) tighter(o rateReport) bool {
	rr, or := r.requests(), o.requests()
	return rr < or || (rr == or && r.reset.After(o.reset))
}

// ratePolicy is what a RateLimit-Policy item tells a client about a quota policy.
type ratePolicy struct {
	window time.Duration

	// units is the policy's "qu" parameter, "" for its default, requests.
	units string
}

// rateLimitReports returns the quota windows a response's headers report for a request with the given method: from the
// RateLimit field (draft-ietf-httpapi-ratelimit-headers), read with policies (from RateLimit-Policy) and
// RateLimit-Partition, or else from the RateLimit-*, X-RateLimit-* or X-Rate-Limit-* fields. Of the RateLimit field's
// service limits it keeps the tightest for each method they apply to. retryAfter says the response carries a
// Retry-After the client honours, which takes precedence over an exhausted RateLimit service limit; the separate
// fields are then not read in its place.
func rateLimitReports(h http.Header, method string, now time.Time, retryAfter bool, policies map[string]ratePolicy) []rateReport {
	if v, ok := rateLimitField(h, HeaderRateLimit); ok {
		reports, suppressed := parseRateLimitField(h, v, method, now, retryAfter, policies)
		if len(reports) > 0 || suppressed {
			return reports
		}
	}

	for _, prefix := range []string{headerPrefixRateLimit, headerPrefixXRateLimit, headerPrefixXRateLimitDashed} {
		rem, ok := parseDigits(strings.TrimSpace(h.Get(prefix + headerSuffixRemaining)))
		if !ok {
			continue
		}

		resetValue := h.Get(prefix + headerSuffixReset)
		if resetValue == "" {
			resetValue = h.Get(prefix + headerSuffixResetAfter)
		}

		if rs, ok := parseReset(resetValue, now); ok {
			return []rateReport{{remaining: rem, cost: 1, reset: rs}}
		}
	}

	return nil
}

// parseRateLimitField parses the RateLimit field: a List of service limits, or draft-07's Dictionary (remaining and
// reset). Items it can't use are skipped; a field that isn't a valid Structured Field is ignored. suppressed says an
// exhausted item gave way to Retry-After.
func parseRateLimitField(h http.Header, v, method string, now time.Time, retryAfter bool, policies map[string]ratePolicy) (reports []rateReport, suppressed bool) {
	items, ok := parseSFList(v)
	if !ok {
		reports = parseRateLimitDictionary(v, now)
		if retryAfter && len(reports) > 0 && reports[0].requests() == 0 {
			return nil, true
		}

		return reports, false
	}

	partitions := rateLimitPartitions(h, method)
	byMethod := make(map[string]int)

	for _, it := range items {
		id, ok := policyID(it)
		if !ok {
			continue
		}

		var r rateReport

		if _, draft := it.param(rateLimitParamAvailable); draft {
			pol, known := policies[id]
			r, ok = serviceLimit(it, pol, known, now)
		} else {
			r, ok = legacyServiceLimit(it, now)
		}

		if !ok || !r.reset.After(now) {
			continue
		}

		if retryAfter && r.requests() == 0 {
			// Retry-After takes precedence, and the effective window may be ignored (draft-12, section 7).
			suppressed = true
			continue
		}

		r.method, r.policy = partitions[id], id
		reports = mergeReport(reports, byMethod, r)
	}

	return reports, suppressed
}

// mergeReport adds r to reports, keeping the tighter of r and any report for the same method. byMethod indexes reports
// by method, so merging stays linear in the number of reports a field carries.
func mergeReport(reports []rateReport, byMethod map[string]int, r rateReport) []rateReport {
	if i, seen := byMethod[r.method]; seen {
		if r.tighter(reports[i]) {
			reports[i] = r
		}

		return reports
	}

	byMethod[r.method] = len(reports)

	return append(reports, r)
}

// serviceLimit reads a Service Limit Item (draft-12, section 3.1): available quota "a", effective window "w" (else the
// policy's window), cost "c" and partition key "pk".
func serviceLimit(it sfItem, pol ratePolicy, known bool, now time.Time) (rateReport, bool) {
	a, ok := nonNegativeParam(it, rateLimitParamAvailable)
	if !ok {
		return rateReport{}, false
	}

	var window time.Duration
	if _, present := it.param(rateLimitParamWindow); present {
		w, ok := nonNegativeParam(it, rateLimitParamWindow)
		if !ok {
			return rateReport{}, false
		}

		window = seconds(w)
	} else if known && pol.window > 0 {
		window = pol.window
	} else {
		return rateReport{}, false
	}

	if pk, present := it.param(rateLimitParamPartitionKey); present && pk.kind != sfByteSequence {
		return rateReport{}, false
	}

	r := rateReport{remaining: a, cost: 1, reset: now.Add(window)}

	if _, present := it.param(rateLimitParamCost); present {
		c, ok := nonNegativeParam(it, rateLimitParamCost)
		switch {
		case !ok:
			return rateReport{}, false
		case c > 0:
			r.cost = c
		case a > 0:
			// A request that costs nothing isn't held back by quota that is left.
			return rateReport{}, false
		}

		return r, true
	}

	switch pol.units {
	case "", rateLimitUnitRequests, rateLimitUnitRequest:
	default:
		// Units that aren't requests say nothing about how many requests are left until they run out.
		if a != 0 {
			return rateReport{}, false
		}
	}

	return r, true
}

// legacyServiceLimit reads an item of draft-08 to -11: remaining "r" and reset "t".
func legacyServiceLimit(it sfItem, now time.Time) (rateReport, bool) {
	r, ok := nonNegativeParam(it, rateLimitParamRemaining)
	if !ok {
		return rateReport{}, false
	}

	t, ok := it.param(rateLimitParamReset)
	if !ok || (t.kind != sfInteger && t.kind != sfDecimal) {
		return rateReport{}, false
	}

	rs, ok := parseReset(t.str, now)
	if !ok {
		return rateReport{}, false
	}

	return rateReport{remaining: r, cost: 1, reset: rs}, true
}

// parseRateLimitDictionary reads draft-07's RateLimit field, a Dictionary with remaining and reset (and limit).
func parseRateLimitDictionary(v string, now time.Time) []rateReport {
	dict, ok := parseSFDictionary(v)
	if !ok {
		return nil
	}

	rem, ok := dict[rateLimitKeyRemaining]
	if !ok || rem.kind != sfInteger || rem.num < 0 {
		return nil
	}

	rst, ok := dict[rateLimitKeyReset]
	if !ok || (rst.kind != sfInteger && rst.kind != sfDecimal) {
		return nil
	}

	rs, ok := parseReset(rst.str, now)
	if !ok || !rs.After(now) {
		return nil
	}

	return []rateReport{{remaining: rem.num, cost: 1, reset: rs}}
}

// rateLimitPolicies returns the quota policies of the RateLimit-Policy field (draft-12, section 2), by lower-cased
// identifier, at most maxRememberedPolicies of them; ok says the field is present and well-formed. Items with a
// malformed parameter are skipped.
func rateLimitPolicies(h http.Header) (policies map[string]ratePolicy, ok bool) {
	v, ok := rateLimitField(h, HeaderRateLimitPolicy)
	if !ok {
		return nil, false
	}

	items, ok := parseSFList(v)
	if !ok {
		return nil, false
	}

	policies = make(map[string]ratePolicy, min(len(items), maxRememberedPolicies))
	for _, it := range items {
		if len(policies) == maxRememberedPolicies {
			break
		}

		id, ok := policyID(it)
		if !ok {
			continue
		}

		if _, seen := policies[id]; seen {
			continue
		}

		if _, ok := nonNegativeParam(it, rateLimitParamQuota); !ok {
			continue
		}

		var pol ratePolicy

		if qu, present := it.param(rateLimitParamQuotaUnit); present {
			if qu.kind != sfString {
				continue
			}

			pol.units = qu.str
		}

		if _, present := it.param(rateLimitParamWindow); present {
			w, ok := nonNegativeParam(it, rateLimitParamWindow)
			if !ok || w == 0 {
				continue
			}

			pol.window = seconds(w)
		}

		if pk, present := it.param(rateLimitParamPartitionKey); present && pk.kind != sfByteSequence {
			continue
		}

		policies[id] = pol
	}

	return policies, true
}

// policyMemory is how long a host's RateLimit-Policy field is remembered.
func policyMemory(policies map[string]ratePolicy) time.Duration {
	var longest time.Duration
	for _, p := range policies {
		longest = max(longest, p.window)
	}

	if longest > maxPolicyMemory/policyMemoryFactor {
		return maxPolicyMemory
	}

	return max(longest*policyMemoryFactor, minPolicyMemory)
}

// rateLimitField returns the value of the field name in h, its field lines joined with ", ", or false when it is absent
// or larger than maxRateLimitFieldBytes: the limiter reads it with its lock held, so a field of any size could hold up
// every host's requests.
func rateLimitField(h http.Header, name string) (string, bool) {
	lines := h.Values(name)
	if len(lines) == 0 {
		return "", false
	}

	size := 2 * (len(lines) - 1)
	for _, line := range lines {
		if size += len(line); size > maxRateLimitFieldBytes {
			return "", false
		}
	}

	return strings.Join(lines, ", "), true
}

// rateLimitPartitions returns, by lower-cased policy identifier, the request method each policy of the
// RateLimit-Partition field (draft-12, section 4) is confined to: the method its "method" dimension names, or, when the
// dimension varies across partitions (a Boolean true), the method of the request the response answered. Other
// dimensions can't be computed by the client, so it predicts no partition keys from them.
func rateLimitPartitions(h http.Header, method string) map[string]string {
	v, ok := rateLimitField(h, HeaderRateLimitPartition)
	if !ok {
		return nil
	}

	items, ok := parseSFList(v)
	if !ok {
		return nil
	}

	partitions := make(map[string]string, len(items))
	for _, it := range items {
		id, ok := policyID(it)
		if !ok {
			continue
		}

		if _, seen := partitions[id]; seen {
			continue
		}

		m, ok := it.param(rateLimitDimensionMethod)
		if !ok {
			continue
		}

		switch {
		case m.kind == sfBoolean && m.flag:
			partitions[id] = canonicalMethod(method)
		case m.kind == sfToken || m.kind == sfString:
			partitions[id] = canonicalMethod(m.str)
		}
	}

	return partitions
}

// policyID returns a quota policy's identifier, compared case-insensitively whether a Token or a String (draft-12,
// section 2.1).
func policyID(it sfItem) (string, bool) {
	if it.kind != sfToken && it.kind != sfString {
		return "", false
	}

	return strings.ToLower(it.str), true
}

func nonNegativeParam(it sfItem, key string) (int64, bool) {
	v, ok := it.param(key)
	if !ok || v.kind != sfInteger || v.num < 0 {
		return 0, false
	}

	return v.num, true
}

// seconds converts a count of seconds to a Duration, saturating rather than overflowing.
func seconds(n int64) time.Duration {
	if n > int64(math.MaxInt64/time.Second) {
		return math.MaxInt64
	}

	return time.Duration(n) * time.Second
}

// canonicalMethod is method in the upper case form the RateLimit-Partition "method" dimension uses, with net/http's
// empty method as GET.
func canonicalMethod(method string) string {
	if method == "" {
		return http.MethodGet
	}

	return strings.ToUpper(method)
}

// retryAfterGiven reports whether resp is a 429 or 503 with a valid Retry-After, even one of zero or in the past: the
// field then takes precedence over the RateLimit field (draft-12, section 7).
func retryAfterGiven(resp *http.Response) bool {
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusServiceUnavailable {
		return false
	}

	v := strings.TrimSpace(resp.Header.Get(HeaderRetryAfter))
	if v == "" {
		return false
	}

	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return n >= 0 && n <= int64(math.MaxInt64/time.Second) // the range retryAfter honours.
	}

	_, err := http.ParseTime(v)

	return err == nil
}

// mulSat is a*b for non-negative a and b, saturating at [math.MaxInt64].
func mulSat(a, b int64) int64 {
	if a != 0 && b > math.MaxInt64/a {
		return math.MaxInt64
	}

	return a * b
}

func parseReset(s string, now time.Time) (time.Time, bool) {
	s = strings.TrimSpace(s)

	whole, frac, _ := strings.Cut(s, ".")
	if _, ok := parseDigits(whole); !ok {
		return time.Time{}, false
	}

	if frac != "" {
		if _, ok := parseDigits(frac); !ok {
			return time.Time{}, false
		}
	}

	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsInf(f, 0) {
		return time.Time{}, false
	}

	switch {
	case f > 1e12:
		return time.UnixMilli(int64(f)), true
	case f > 1e9:
		sec := math.Floor(f)
		return time.Unix(int64(sec), int64((f-sec)*1e9)), true
	default:
		return now.Add(time.Duration(f * float64(time.Second))), true
	}
}

// WithMaxWait sets the longest Wait will block for a reset (default 1 minute). 0 fails fast whenever the quota is
// exhausted; a negative value means no limit.
func WithMaxWait(d time.Duration) RateLimiterOption {
	return func(l *HeaderRateLimiter) { l.maxWait = d }
}

// WithMaxHold sets the longest one response can hold a host back: a Retry-After pause or a quota window's reset
// further off is cut to it (default a day). A negative value means no limit; 0 keeps the default.
func WithMaxHold(d time.Duration) RateLimiterOption {
	return func(l *HeaderRateLimiter) { l.maxHold = d }
}

// HeaderRateLimiter tracks each host's quota from its response headers, and honours Retry-After on 429/503. A pause or
// a reset more than a day off is cut to a day (see WithMaxHold), so no one response can hold a host back for longer. A RateLimit,
// RateLimit-Policy or RateLimit-Partition field over 64 KiB is ignored, as a malformed one is.
//
// It reads the RateLimit field of the IETF RateLimit header fields draft (draft-ietf-httpapi-ratelimit-headers-12):
// each service limit's available quota ("a") lasts for its effective window ("w"), or for the window of the matching
// RateLimit-Policy item when "w" is absent. A host's RateLimit-Policy field is remembered, for twice its longest window
// (between a minute and a day), for responses that leave it out, until another replaces it. Quota is tracked in the
// policy's units and each request takes its cost ("c"), 1 if none was given; without a cost, a policy whose quota unit
// ("qu") isn't requests limits only once its quota is exhausted. Of several service limits in one response, the
// tightest is tracked: the fewest requests left, and of exhausted ones the longest wait. A policy whose
// RateLimit-Partition item has a "method" dimension holds back only requests with that method (the method named, or
// the answered request's when the dimension just varies); a window reported without one applies to every method. The
// partition key ("pk") is not used to tell quotas apart. Unknown parameters are ignored and items with a malformed
// parameter skipped. A field that isn't a valid Structured Field is ignored, as the draft requires, even where an
// earlier, lenient parser read it (upper-case keys, spaces around "=" or before ";", a trailing comma, say), and the
// fields below are read instead. A valid Retry-After on a 429 or 503, even zero or in the past, takes precedence over
// an exhausted service limit, which is then dropped without falling back to those fields. Also read are the "r" and "t"
// parameters of drafts 08 to 11 and draft-07's Dictionary (remaining and reset), and, without a usable RateLimit field,
// the RateLimit-*, X-RateLimit-* and X-Rate-Limit-* fields (Remaining with Reset or Reset-After).
//
// A host can report several quota windows at once (GitHub's core and search limits, say), so the limiter keeps up to
// four per host. A report updates a tracked window only when both apply to the same method (or to every method) and
// name the same policy (or none), and their resets are close (within 1s or an eighth of the time left, whichever is
// larger): it can lower the remaining quota but never raise it, because it may predate requests admitted since. Any
// other report adds a window beside the ones already tracked. Reports whose reset has already passed are ignored. So a
// host that reports one quota both with a policy name and without one (an "r"/"t" item alternating with X-RateLimit-*
// fields, say) has it tracked as two windows, each lowered only by its own form; that errs toward waiting.
//
// A sliding window (or token bucket) reports a reset that moves forward with the clock, and its remaining count can
// rise again. A report whose reset is later than a tracked window's by the time since that window was last set (within
// 1s) is taken as the same window moving forward: it may then raise the count, to the reported units less the requests
// to the host still in flight (admitted by Wait and not yet answered through Update), and it moves the window's reset.
// Responses Update is given that were served from the cache never raise a count. Only this package's cache transport
// (WithETagCache, NewCacheTransport) makes a response count as served from the cache (see FromCache): a server's or an
// upstream proxy's X-Cache header never does, so without a cache every response is taken as live.
//
// Each Wait spends a request's cost from every live window that applies to its method, so concurrent callers don't all
// send on the same reported unit, and waits until each such window has a request's cost left. That cost is the last
// one the window's policy reported, since the draft gives it for similar requests: after an expensive request, a
// cheaper one may wait until the next report or the reset, though the quota left would cover it. Retry-After pauses the
// host for the time the server asked; it does not use up or extend a quota window.
//
// Used as Client.RateLimiter, a *HeaderRateLimiter is charged only for attempts that reach the server: the unit an
// attempt took is handed back when the ETag cache answered it alone (a fresh HIT, or a stale-while-revalidate STALE
// that started no refresh), when it joined a request another caller had sent (WithCoalescing), or when it failed with
// an error wrapping ErrRequestNotSent. A 304 revalidation did reach the server, so it is charged, and its quota fields
// are taken as live: they can raise a sliding window. The Client still waits before the cache, so while the server
// reports a host exhausted even a cache hit waits; one refused beyond MaxWait is then answered by the cache, if it can
// answer without the network (see WithETagCache), and spends nothing.
//
// The zero value is ready to use, with NewHeaderRateLimiter's defaults.
type HeaderRateLimiter struct {
	mu sync.Mutex
	// set by NewHeaderRateLimiter; false means its defaults.
	configured bool

	maxWait time.Duration

	// maxHold is WithMaxHold's limit: 0 for the default, negative for none.
	maxHold time.Duration
	hosts   map[string]*hostLimit
	sweepAt int
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
	// jitter returns how much longer than wait a held request sleeps (see resetJitter).
	jitter func(wait time.Duration) time.Duration
}

type hostLimit struct {
	// from Retry-After; not a quota window.
	pausedUntil time.Time

	// live quota windows, at most maxWindows.
	windows []quota

	// inFlight counts requests admitted by Wait and not yet answered through Update or settled. Through the public Wait
	// and Update it is approximate, both ways (see HeaderRateLimiter.Wait).
	inFlight int64

	nextID uint64

	// policies is the host's last RateLimit-Policy field, remembered until policiesUntil for responses that leave it
	// out (draft-12, section 5.1).
	policies      map[string]ratePolicy
	policiesUntil time.Time
}

type quota struct {
	// remaining is in the policy's quota units, of which a request takes cost (at least 1).
	remaining int64

	cost  int64
	reset time.Time
	// when a report last set remaining and reset.
	set time.Time

	// tells the window from others tracked for the host.
	id uint64

	// times a report lowered remaining.
	cuts uint64

	// method, if set, confines the window to requests with that method; a window reported without a
	// RateLimit-Partition "method" dimension applies to every method.
	method string

	// policy is the lower-cased RateLimit policy identifier, "" for fields without one; only reports of the same
	// policy and method update the window.
	policy string
}

func (w quota) appliesTo(method string) bool {
	return w.method == "" || w.method == method
}

func (w quota) exhausted() bool {
	return w.remaining < max(w.cost, 1)
}

func (w quota) requests() int64 {
	return w.remaining / max(w.cost, 1)
}

func (h *hostLimit) prune(now time.Time) {
	h.windows = slices.DeleteFunc(h.windows, func(w quota) bool { return !now.Before(w.reset) })
	if !now.Before(h.policiesUntil) {
		h.policies = nil
	}
}

func (h *hostLimit) idle(now time.Time) bool {
	return len(h.windows) == 0 && !now.Before(h.pausedUntil) && !now.Before(h.policiesUntil)
}

func (w quota) moves(now, reset time.Time) (bool, time.Duration) {
	shift := reset.Sub(w.reset)
	off := (shift - now.Sub(w.set)).Abs()

	return shift > 0 && off <= sameWindowSlack, off
}

//nolint:gocyclo
func (h *hostLimit) report(now time.Time, r rateReport, cached bool) {
	rem, reset := r.remaining, r.reset
	best, bestDiff := -1, time.Duration(0)

	for i, w := range h.windows {
		if w.method != r.method || w.policy != r.policy {
			continue
		}

		diff := reset.Sub(w.reset).Abs()

		match := diff <= max(sameWindowSlack, minTime(reset, w.reset).Sub(now)/sameWindowFraction)
		if moving, off := w.moves(now, reset); moving {
			match, diff = true, min(diff, off)
		}

		if match && (best < 0 || diff < bestDiff) {
			best, bestDiff = i, diff
		}
	}

	if best >= 0 {
		w := &h.windows[best]
		// Quota units, not requests, are compared, so a report with a different cost neither pins the window at the
		// request count a dearer request left, nor raises it beyond the units the server reports.
		w.cost = max(r.cost, 1)

		held := mulSat(h.inFlight, w.cost)
		if moving, _ := w.moves(now, reset); moving && !cached && rem-held > w.remaining {
			// The server has units back that local accounting has spent; keep back the requests it can't have counted
			// yet.
			w.remaining, w.reset, w.set = rem-held, reset, now
			return
		}

		if rem < w.remaining {
			w.cuts++
		}

		w.remaining = min(w.remaining, rem)
		if r.requests() == 0 && reset.After(w.reset) {
			w.reset = reset
		}

		return
	}

	h.windows = append(h.windows, quota{
		remaining: rem, cost: max(r.cost, 1), reset: reset, set: now, id: h.nextID, method: r.method, policy: r.policy,
	})

	h.nextID++
	if len(h.windows) > maxWindows {
		// Evict the least restrictive window: most requests left, then the earliest reset.
		evict := 0
		for i, w := range h.windows {
			e := h.windows[evict]
			if w.requests() > e.requests() || (w.requests() == e.requests() && w.reset.Before(e.reset)) {
				evict = i
			}
		}

		h.windows = slices.Delete(h.windows, evict, evict+1)
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}

// NewHeaderRateLimiter returns a HeaderRateLimiter with a 1 minute MaxWait unless opts say otherwise.
func NewHeaderRateLimiter(opts ...RateLimiterOption) *HeaderRateLimiter {
	l := &HeaderRateLimiter{
		configured: true,
		maxWait:    time.Minute,
		hosts:      make(map[string]*hostLimit),
		sweepAt:    64,
		now:        time.Now,
		sleep:      sleepContext,
		jitter:     resetJitter,
	}
	for _, opt := range opts {
		opt(l)
	}

	return l
}

// maxHoldFor returns the longest one response may hold a host back (see WithMaxHold), or false when there is no limit.
func (l *HeaderRateLimiter) maxHoldFor() (time.Duration, bool) {
	switch {
	case l.maxHold < 0:
		return 0, false
	case l.maxHold == 0:
		return maxRateLimitHold, true
	default:
		return l.maxHold, true
	}
}

// maxWaitFor returns MaxWait: NewHeaderRateLimiter's minute in a zero HeaderRateLimiter.
func (l *HeaderRateLimiter) maxWaitFor() time.Duration {
	if !l.configured {
		return time.Minute
	}

	return l.maxWait
}

func (l *HeaderRateLimiter) timeNow() time.Time {
	if l.now == nil {
		return time.Now()
	}

	return l.now()
}

func (l *HeaderRateLimiter) pause(ctx context.Context, d time.Duration) error {
	if l.sleep == nil {
		return sleepContext(ctx, d)
	}

	return l.sleep(ctx, d)
}

// Wait implements [RateLimiter], blocking until req's host may be sent another request or returning why it may not.
//
// A Client given a *HeaderRateLimiter itself pairs each admission with its outcome. Called directly, or through a
// RateLimiter wrapping it, Wait and Update can't be paired, so the count of requests in flight, which holds back a
// window the server reports has quota again, is approximate: a request admitted before its host had any limiter state
// isn't counted, but its Update still uncounts one, so a window may be raised slightly early; and a request that never
// gets an Update stays counted, holding windows back until the host's limiter state expires.
func (l *HeaderRateLimiter) Wait(ctx context.Context, req *http.Request) error {
	_, err := l.reserve(ctx, req)
	return err
}

type reservation struct {
	l    *HeaderRateLimiter
	host string
	// the state charged; nil if reserve found none.
	h *hostLimit

	// each window reserve decremented, and by how many quota units.
	charged []windowMark
	costs   []int64

	// reserve incremented h.inFlight.
	counted bool

	once sync.Once
}

func (l *HeaderRateLimiter) reserve(ctx context.Context, req *http.Request) (*reservation, error) {
	host := hostKey(req.URL)
	method := canonicalMethod(req.Method)

	res := &reservation{l: l, host: host}
	for {
		l.mu.Lock()
		h := l.hosts[host]

		now := l.timeNow()
		if h == nil {
			l.mu.Unlock()
			return res, nil
		}

		h.prune(now)

		if h.idle(now) {
			delete(l.hosts, host)
			l.mu.Unlock()

			return res, nil
		}

		wait := h.pausedUntil.Sub(now)
		for _, w := range h.windows {
			if w.appliesTo(method) && w.exhausted() {
				wait = max(wait, w.reset.Sub(now))
			}
		}

		if wait <= 0 {
			res.h, res.counted = h, true
			res.charged = make([]windowMark, 0, len(h.windows))

			res.costs = make([]int64, 0, len(h.windows))
			for i := range h.windows {
				w := &h.windows[i]
				if !w.appliesTo(method) {
					continue
				}

				cost := max(w.cost, 1)
				w.remaining -= cost
				res.charged = append(res.charged, windowMark{id: w.id, cuts: w.cuts})
				res.costs = append(res.costs, cost)
			}

			h.inFlight++
			l.mu.Unlock()

			return res, nil
		}
		l.mu.Unlock()

		if maxWait := l.maxWaitFor(); maxWait >= 0 && wait > maxWait {
			return nil, fmt.Errorf("%w: %s quota exhausted, resets in %v (max wait %v)", ErrRateLimited, host, wait, maxWait)
		}

		if l.jitter != nil {
			wait += l.jitter(wait)
		}

		if err := l.pause(ctx, wait); err != nil {
			return nil, err
		}
	}
}

// resetJitter returns a random delay of up to a tenth of wait, at most maxResetJitter. Requests held until a quota
// resets or a pause ends sleep that much longer, each by a different amount, so they don't all go at that instant: the
// limiter doesn't know the next window's size until a response reports it, and the first responses back slow the
// requests still sleeping.
func resetJitter(wait time.Duration) time.Duration {
	upper := min(wait/10, maxResetJitter)
	if upper <= 0 {
		return 0
	}

	//nolint:gosec // The value is wake-up jitter, not a secret.
	return time.Duration(rand.Int64N(int64(upper) + 1))
}

func (r *reservation) settle(answered *http.Request, resp *http.Response, sent bool) {
	if r == nil {
		return
	}

	r.once.Do(func() {
		if !sent {
			r.refund()
			return
		}

		l := r.l
		if resp == nil {
			// Sent but unanswered: the server may have counted it, so its quota stays spent, but it is no longer in
			// flight.
			l.mu.Lock()
			r.release()
			l.mu.Unlock()

			return
		}

		now := l.timeNow()
		l.mu.Lock()
		defer l.mu.Unlock()

		r.release()
		l.learn(answered, resp, now, false)
	})
}

func (r *reservation) refund() {
	l := r.l
	l.mu.Lock()
	defer l.mu.Unlock()

	if r.h == nil || l.hosts[r.host] != r.h {
		return // nothing taken, or the state it was taken from is gone.
	}

	for j, m := range r.charged {
		for i := range r.h.windows {
			if w := &r.h.windows[i]; w.id == m.id {
				if w.cuts == m.cuts {
					w.remaining += r.costs[j]
				}

				break
			}
		}
	}

	r.release()
}

func (r *reservation) release() {
	if r.counted && r.l.hosts[r.host] == r.h && r.h.inFlight > 0 {
		r.h.inFlight--
	}
}

// Update implements [RateLimiter], learning the host's limits from resp's rate limit headers. Called directly, or
// through a wrapper, it counts the request as no longer in flight only approximately (see Wait).
func (l *HeaderRateLimiter) Update(req *http.Request, resp *http.Response) {
	if resp == nil {
		return
	}

	now := l.timeNow()
	l.mu.Lock()
	defer l.mu.Unlock()
	// The request Wait admitted is the first of a redirect chain the HTTPClient followed, whose host may differ from
	// the one that answered. (A StandardClient hop reaches Wait cut off from the outer client's chain, so it is its own
	// origin.)
	origin := req
	for origin.Response != nil && origin.Response.Request != nil {
		origin = origin.Response.Request
	}

	if o := l.hosts[hostKey(origin.URL)]; o != nil && o.inFlight > 0 {
		o.inFlight--
	}

	var cached bool
	if rep := attemptReportFrom(req.Context()); rep != nil {
		// Called by Do, whose report knows how the attempt was answered even when a middleware rebuilt the response,
		// and counts the cache's 504 for only-if-cached as cached.
		cached = rep.fromCache()
	} else {
		// Outside Do, only a response this package's cache built counts as cached (see FromCache): a server's or an
		// upstream proxy's X-Cache never does.
		cached = FromCache(resp)
	}

	l.learn(req, resp, now, cached)
}

//nolint:gocyclo
func (l *HeaderRateLimiter) learn(req *http.Request, resp *http.Response, now time.Time, cached bool) {
	ra, paused := retryAfter(resp)
	paused = paused && ra > 0

	hold, bounded := l.maxHoldFor()
	if bounded {
		ra = min(ra, hold)
	}

	host := hostKey(req.URL)
	h := l.hosts[host]

	policies, fresh := rateLimitPolicies(resp.Header)
	if !fresh && h != nil && now.Before(h.policiesUntil) {
		policies = h.policies
	}
	// A reset at or before now describes a window that has already ended.
	reports := slices.DeleteFunc(rateLimitReports(resp.Header, req.Method, now, retryAfterGiven(resp), policies),
		func(r rateReport) bool { return !r.reset.After(now) })
	for i := range reports {
		if limit := now.Add(hold); bounded && reports[i].reset.After(limit) {
			reports[i].reset = limit
		}
	}

	remember := fresh && (h != nil || len(policies) > 0)
	if !paused && len(reports) == 0 && !remember {
		return
	}

	if h == nil {
		h = &hostLimit{}

		if l.hosts == nil {
			l.hosts = make(map[string]*hostLimit)
		}

		l.hosts[host] = h
	}

	if paused {
		if until := now.Add(ra); until.After(h.pausedUntil) {
			h.pausedUntil = until
		}
	}

	if remember {
		// A new RateLimit-Policy field replaces the one remembered.
		h.policies, h.policiesUntil = policies, now.Add(policyMemory(policies))
		if len(policies) == 0 {
			h.policies, h.policiesUntil = nil, time.Time{}
		}
	}

	if len(reports) > 0 {
		h.prune(now)

		for _, r := range reports {
			h.report(now, r, cached)
		}
	}

	l.sweep(now)
}

func (l *HeaderRateLimiter) sweep(now time.Time) {
	if len(l.hosts) < l.sweepAt {
		return
	}

	for host, h := range l.hosts {
		h.prune(now)

		if h.idle(now) {
			delete(l.hosts, host)
		}
	}

	l.sweepAt = max(64, 2*len(l.hosts))
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
