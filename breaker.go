package resilient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"time"
)

// CircuitState is the state of one host's circuit.
type CircuitState int

// String returns the state's name: "closed", "open", "half-open", or "unknown".
func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	}

	return "unknown"
}

// WithFailureThreshold sets how many consecutive failures open a circuit (default 5). Values < 1 are ignored.
func WithFailureThreshold(n int) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) {
		if n > 0 {
			b.threshold = n
		}
	}
}

// WithOpenDuration sets how long a circuit stays open before probing (default 30s). Values <= 0 are ignored.
func WithOpenDuration(d time.Duration) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) {
		if d > 0 {
			b.openDuration = d
		}
	}
}

// WithHalfOpenProbes sets how many requests may probe a half-open circuit at once (default 1). Values < 1 are ignored.
func WithHalfOpenProbes(n int) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) {
		if n > 0 {
			b.probes = n
		}
	}
}

// WithFailurePredicate replaces DefaultIsFailure. A nil f is ignored. Through Client, f is given what the server did,
// as CircuitBreaker describes: nothing for a cache answer made without the network, the built response for an entry
// the cache revalidated (a 200 for a stored 200), but the 304 for a stored 5xx it revalidated.
func WithFailurePredicate(f func(req *http.Request, resp *http.Response, err error) bool) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) {
		if f != nil {
			b.isFailure = f
		}
	}
}

// WithSlowCallThreshold makes the breaker count an attempt that the caller's deadline cut off, which it otherwise
// ignores, when the server had been given at least d to answer: the caller's context ended with
// [context.DeadlineExceeded] (not [context.Canceled]), no response headers arrived, and the request had been in flight for
// d or longer. In flight means from when the transport finished writing the attempt's first request to the server
// until the attempt returned, so time spent waiting on Client.RateLimiter, in Middleware, in a cache lookup, for a
// free connection (MaxConnsPerHost, an HTTP/2 stream slot), dialling or in the TLS handshake doesn't count. Such a
// result is then judged like any other (DefaultIsFailure counts it as a failure).
//
// The moment of writing comes from an [httptrace.ClientTrace] that Do adds to the attempt's context (composed with any
// the caller set), so it needs a transport that reports WroteRequest, as net/http's (HTTP/1 and HTTP/2) does. That is
// reported only once the whole request, body included, has been written, so a large upload that the server stops
// reading, or reads slowly, isn't timed until its last byte is sent, and isn't counted if that never happens. An
// attempt for which it never fired is not counted: one never written, one sent by a transport that doesn't support
// httptrace, one whose Middleware sent it on with a context of its own, and, with WithCoalescing, a caller that joined
// another's request, whose trace is the first caller's. So is a result whose timing is unknown, such as one from a
// request Allow got from elsewhere.
//
// Through Do, results are attributed to the requested host: a host that redirects at once to one that hangs is the one
// whose circuit opens, since the attempt was in flight from the first request's write. Through StandardClient, each
// redirect hop is an attempt of its own and is attributed to its own host.
//
// Without it (the default), a server that hangs never opens its circuit while callers' deadlines are shorter than
// Client.AttemptTimeout, since every attempt is then the caller giving up. Choose d well above the server's normal
// response time and below the callers' deadlines. Values <= 0 are ignored.
func WithSlowCallThreshold(d time.Duration) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) {
		if d > 0 {
			b.slowCall = d
		}
	}
}

// WithStateChangeHook sets a function called (outside the breaker's lock) whenever a host's circuit changes state. host
// is "scheme://host[:port]" in lower case, without the scheme's default port.
func WithStateChangeHook(f func(host string, from, to CircuitState)) CircuitBreakerOption {
	return func(b *HostCircuitBreaker) { b.onChange = f }
}

// DefaultIsFailure treats transport errors (including attempt timeouts) and 5xx responses as failures. 4xx responses,
// including 429, show the server is healthy and are not.
func DefaultIsFailure(_ *http.Request, resp *http.Response, err error) bool {
	return err != nil || (resp != nil && resp.StatusCode >= 500)
}

// HostCircuitBreaker keeps a circuit per origin (scheme://host[:port]), whatever its spelling. A circuit opens after consecutive failures,
// refuses requests while open, then lets a limited number of probes through: a successful probe closes it, a failed one
// reopens it. Results whose error wraps ErrRequestNotSent (including answers the ETag cache gave without the network)
// are ignored, and so are results of requests whose context had ended: through Client that is the caller's context, so
// the caller giving up is ignored while Client.Timeout or AttemptTimeout cutting an attempt short counts as a failure.
// So with callers' deadlines shorter than Client.AttemptTimeout, a server that hangs is never counted against: set
// AttemptTimeout below them, or use WithSlowCallThreshold, to count such attempts.
// Only hosts with recent failures or a non-closed circuit are tracked, so memory stays proportional to the hosts that
// are misbehaving. As more hosts are tracked, idle ones are forgotten: a closed circuit whose last failure is older than
// the open duration, and an open or half-open one with no probe in flight whose open duration has passed twice over
// (it would let the next request through anyway). Forgetting an open or half-open circuit closes it, which the
// state-change hook is told about. Idle circuits are looked for only when a failure starts tracking a new host, so
// without new failing hosts, idle ones stay tracked, and their memory held, until their hosts are contacted again.
//
// The zero value is ready to use, with NewCircuitBreaker's defaults.
type HostCircuitBreaker struct {
	mu           sync.Mutex
	threshold    int
	openDuration time.Duration
	probes       int
	// 0: attempts the caller's deadline cut off are ignored
	slowCall time.Duration

	isFailure func(*http.Request, *http.Response, error) bool
	onChange  func(host string, from, to CircuitState)
	hosts     map[string]*circuit
	// sweep idle circuits once this many hosts are tracked.
	sweepAt int

	// the last sweep: idle circuits are also swept once the open duration has passed since it.
	sweptAt time.Time

	now func() time.Time
}

// NewCircuitBreaker returns a HostCircuitBreaker: 5 consecutive failures open a circuit for 30s, then 1 probe is
// allowed, unless opts say otherwise.
func NewCircuitBreaker(opts ...CircuitBreakerOption) *HostCircuitBreaker {
	b := &HostCircuitBreaker{
		threshold:    5,
		openDuration: 30 * time.Second,
		probes:       1,
		isFailure:    DefaultIsFailure,
		hosts:        make(map[string]*circuit),
		now:          time.Now,
	}
	for _, opt := range opts {
		opt(b)
	}

	return b
}

// The settings below fall back to NewCircuitBreaker's defaults in a zero HostCircuitBreaker. Options never set them
// to zero values, so a zero value always means unset.

func (b *HostCircuitBreaker) failureThreshold() int {
	if b.threshold < 1 {
		return 5
	}

	return b.threshold
}

func (b *HostCircuitBreaker) openFor() time.Duration {
	if b.openDuration <= 0 {
		return 30 * time.Second
	}

	return b.openDuration
}

func (b *HostCircuitBreaker) maxProbes() int {
	if b.probes < 1 {
		return 1
	}

	return b.probes
}

func (b *HostCircuitBreaker) failure(req *http.Request, resp *http.Response, err error) bool {
	if b.isFailure == nil {
		return DefaultIsFailure(req, resp, err)
	}

	return b.isFailure(req, resp, err)
}

func (b *HostCircuitBreaker) timeNow() time.Time {
	if b.now == nil {
		return time.Now()
	}

	return b.now()
}

// hostKey returns the key u's origin has in the circuit breaker and rate limiter: "scheme://host[:port]" in lower case,
// without the scheme's default port, so that every spelling of an origin shares one circuit and one limit.
func hostKey(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)

	return scheme + "://" + normaliseHost(scheme, u.Host)
}

// Allow implements [CircuitBreaker]: it refuses req with [ErrCircuitOpen] while its host's circuit is open, or
// half-open with every probe slot taken, and otherwise returns the func that records the attempt's outcome.
func (b *HostCircuitBreaker) Allow(req *http.Request) (func(*http.Response, error), error) {
	host := hostKey(req.URL)

	b.mu.Lock()

	var (
		changes []stateChange
		err     error
		probe   bool
		gen     uint64 // 0 for an untracked (healthy) host.
	)

	if c, tracked := b.hosts[host]; tracked {
		if c.state == CircuitOpen && b.timeNow().Sub(c.openedAt) >= b.openFor() {
			changes = append(changes, b.transition(host, c, CircuitHalfOpen))
		}

		switch c.state {
		case CircuitOpen:
			err = fmt.Errorf("%w: %s", ErrCircuitOpen, host)
		case CircuitHalfOpen:
			if c.inFlight >= b.maxProbes() {
				err = fmt.Errorf("%w: %s (probing)", ErrCircuitOpen, host)
			} else {
				c.inFlight++
				probe = true
			}
		}

		gen = c.gen
	}
	b.mu.Unlock()
	b.notify(changes)

	if err != nil {
		return nil, err
	}

	var once sync.Once

	return func(resp *http.Response, rerr error) {
		once.Do(func() { b.record(req, host, gen, probe, resp, rerr) })
	}, nil
}

//nolint:gocyclo
func (b *HostCircuitBreaker) record(req *http.Request, host string, gen uint64, probe bool, resp *http.Response, err error) {
	// Caller cancellation and attempts that never reached the server say nothing about the server's health, unless the
	// caller's deadline cut off an attempt the server had long enough to answer.
	ignored := req.Context().Err() != nil && !b.slow(req, resp) || errors.Is(err, ErrRequestNotSent)
	failed := !ignored && b.failure(req, resp, err)

	var changes []stateChange

	b.mu.Lock()

	c, tracked := b.hosts[host]
	if !tracked && gen == 0 && failed {
		// Healthy hosts aren't tracked; start on the first failure.
		c = &circuit{}

		if b.hosts == nil {
			b.hosts = make(map[string]*circuit)
		}

		changes = b.sweep(b.timeNow())
		b.hosts[host] = c
		tracked = true
	}

	if tracked && c.gen == gen {
		switch {
		case c.state == CircuitHalfOpen && probe:
			c.inFlight--

			if !ignored {
				to := CircuitClosed
				if failed {
					to = CircuitOpen
				}

				changes = append(changes, b.transition(host, c, to))
			}
		case c.state == CircuitClosed && !ignored:
			if !failed {
				delete(b.hosts, host) // healthy again: nothing to remember.
			} else if c.failures++; c.failures >= b.failureThreshold() {
				changes = append(changes, b.transition(host, c, CircuitOpen))
			} else {
				c.changed = b.timeNow()
			}
		}
	}
	b.mu.Unlock()
	b.notify(changes)
}

// slow reports whether an attempt whose caller's context has ended is one WithSlowCallThreshold counts: the caller's
// deadline passed, no response arrived, and the request was in flight for the threshold or longer.
func (b *HostCircuitBreaker) slow(req *http.Request, resp *http.Response) bool {
	if b.slowCall <= 0 || resp != nil || req.Context().Err() != context.DeadlineExceeded {
		return false
	}

	d, ok := attemptReportFrom(req.Context()).inFlight()

	return ok && d >= b.slowCall
}

// State reports host's circuit state; host is "scheme://host[:port]", in any case and with or without the scheme's
// default port. A circuit whose open duration has passed reports half-open.
func (b *HostCircuitBreaker) State(host string) CircuitState {
	if u, err := url.Parse(host); err == nil && u.Host != "" {
		host = hostKey(u)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	c, ok := b.hosts[host]
	if !ok {
		return CircuitClosed
	}

	if c.state == CircuitOpen && b.timeNow().Sub(c.openedAt) >= b.openFor() {
		return CircuitHalfOpen
	}

	return c.state
}

func (b *HostCircuitBreaker) transition(host string, c *circuit, to CircuitState) stateChange {
	change := stateChange{host: host, from: c.state, to: to}
	c.state = to
	c.gen++
	c.failures = 0
	c.inFlight = 0

	c.changed = b.timeNow()
	if to == CircuitOpen {
		c.openedAt = c.changed
	}

	return change
}

// sweep forgets idle circuits (see HostCircuitBreaker), like HeaderRateLimiter.sweep, once at least 64 hosts are
// tracked and their number has doubled since the last sweep, or the open duration has passed since it. Results for a
// forgotten circuit are then ignored, as for any circuit that has moved on. A forgotten open or half-open circuit is
// closed from then on, so sweep returns that change, for the caller to report once it has released b.mu.
func (b *HostCircuitBreaker) sweep(now time.Time) []stateChange {
	open := b.openFor()
	if n := len(b.hosts); n < 64 || n < b.sweepAt && now.Sub(b.sweptAt) < open {
		return nil
	}

	var changes []stateChange

	for host, c := range b.hosts {
		switch {
		case c.state == CircuitClosed && now.Sub(c.changed) >= open:
			delete(b.hosts, host)
		case c.state != CircuitClosed && c.inFlight == 0 && now.Sub(c.openedAt) >= 2*open:
			changes = append(changes, stateChange{host: host, from: c.state, to: CircuitClosed})
			delete(b.hosts, host)
		}
	}

	b.sweepAt, b.sweptAt = 2*len(b.hosts), now

	return changes
}

func (b *HostCircuitBreaker) notify(changes []stateChange) {
	if b.onChange == nil {
		return
	}

	for _, ch := range changes {
		b.onChange(ch.host, ch.from, ch.to)
	}
}

type attemptReport struct {
	mu sync.Mutex
	// some hop of the attempt went past the cache.
	network bool

	// the last cache-handled hop was answered without the network.
	offline bool

	// the last cache-handled hop served STALE in place of resp/err.
	masked bool

	// the last cache-handled hop answered with a response the cache built: fresh, stale or validated.
	cached bool

	// the masked response (body drained and closed), or nil.
	resp *http.Response

	// the masked error, or nil.
	err error

	// the 304 that validated the entry the last cache-handled hop was answered from (body drained), which the breaker
	// is told about in place of the response built from the entry: the server answered the 304, not, say, the stored
	// 501; nil otherwise.
	notModified *http.Response

	// abandon, one for each response a cacheTransport began storing during the attempt (see teeIntoCache), stops that
	// store, for a response Do rejects (see abandonStores).
	abandon []func()

	// the last cache-handled hop was answered with the 504 the cache builds for only-if-cached (see
	// servedGatewayTimeout).
	gatewayTimeout bool

	// a cacheTransport handled at least one hop of the attempt.
	touched bool

	// Do asked neither the breaker nor the rate limiter about the attempt, which had Cache-Control: only-if-cached, so
	// this cache, the Client's own, must answer it alone, whatever Middleware or RequestLogHook did to it since (see
	// markCacheOnly); nil otherwise.
	cacheOnly *cacheTransport

	// requests the attempt caused on the network, for the rate limiter.
	requests int

	// dialing is set when the transport started getting a connection for a request of the attempt, connected when it
	// got one: a failed attempt that was dialing but never connected wrote nothing to any server.
	dialing, connected bool

	// when the transport first finished writing a request of the attempt, or zero if it never did; with endedAt, it
	// times the attempt for WithSlowCallThreshold, in time.Now's monotonic clock.
	wroteAt time.Time

	endedAt time.Time
}

func withAttemptReport(ctx context.Context, r *attemptReport) context.Context {
	return context.WithValue(ctx, attemptReportKey{}, r)
}

func attemptReportFrom(ctx context.Context) *attemptReport {
	r, _ := ctx.Value(attemptReportKey{}).(*attemptReport)
	return r
}

func (r *attemptReport) sent() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.network, r.touched = true, true
	r.requests++
	r.offline, r.masked, r.cached, r.resp, r.err, r.gatewayTimeout = false, false, false, nil, nil, false
	r.notModified = nil
}

// validated records that the hop just sent was answered with a 304, so the response is built from the stored entry.
// notModified is that 304 when the breaker is to be told about it in place of the built response (a stored 5xx), and
// nil otherwise.
func (r *attemptReport) validated(notModified *http.Response) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.cached, r.notModified = true, notModified
}

// storing records that a cacheTransport began storing a response of the attempt, which abandon stops.
func (r *attemptReport) storing(abandon func()) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.abandon = append(r.abandon, abandon)
}

// abandonStores stops every store the attempt began that hasn't completed, so that a response Do rejected (one it
// retries, or one CheckRetry or the response handler failed) is not stored as its body is drained or read for
// RetryError.Body.
func (r *attemptReport) abandonStores() {
	if r == nil {
		return
	}

	r.mu.Lock()
	abandon := r.abandon
	r.abandon = nil
	r.mu.Unlock()

	for _, f := range abandon {
		f()
	}
}

// fromCache reports whether the cache built the attempt's response, so its body doesn't depend on the attempt's
// context. Without a cache transport in the chain it is false, whatever the response's headers say.
func (r *attemptReport) fromCache() bool {
	if r == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.cached
}

func (r *attemptReport) joined() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.requests--
}

func (r *attemptReport) unjoined() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.requests++
}

func (r *attemptReport) refreshStarted() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.touched = true
	r.requests++
}

// traceWrite returns req with a trace in its context, composed with any the caller set, that records in req's
// attemptReport when the transport has written the request, for WithSlowCallThreshold, and whether it ever got a
// connection for it (see neverConnected). Without a report, it returns req.
func traceWrite(req *http.Request) *http.Request {
	r := attemptReportFrom(req.Context())
	if r == nil {
		return req
	}

	return req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		GetConn: func(string) { r.connecting(false) },
		GotConn: func(httptrace.GotConnInfo) { r.connecting(true) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				r.wrote()
			}
		},
	}))
}

// wrote records that the transport has written a request of the attempt to the server. Only the first counts: a
// redirect's or a revalidation's later requests are part of the same attempt.
func (r *attemptReport) wrote() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.wroteAt.IsZero() {
		r.wroteAt = time.Now()
	}
}

// connecting records that the transport started getting a connection for a request of the attempt, or, when got is
// set, that it got one.
func (r *attemptReport) connecting(got bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.dialing = true
	r.connected = r.connected || got
}

// neverConnected reports whether the transport tried to get a connection for the attempt and never got one, so that
// nothing of it reached a server. A transport that reports no connection events (not net/http's) never counts.
func (r *attemptReport) neverConnected() bool {
	if r == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.dialing && !r.connected
}

// ended records that the attempt has returned.
func (r *attemptReport) ended() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.endedAt = time.Now()
}

// inFlight returns how long the attempt was in flight: from when the transport finished writing its first request to
// the server until the attempt returned (or now, if it hasn't). ok is false if no request of it was ever written, as
// far as the transport reported (see WithSlowCallThreshold).
func (r *attemptReport) inFlight() (d time.Duration, ok bool) {
	if r == nil {
		return 0, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.wroteAt.IsZero() {
		return 0, false
	}

	end := r.endedAt
	if end.IsZero() {
		end = time.Now()
	}

	return end.Sub(r.wroteAt), true
}

func (r *attemptReport) reachedNetwork(err error) bool {
	if r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()

		if r.touched {
			return r.requests > 0
		}
	}

	return !errors.Is(err, ErrRequestNotSent)
}

// markCacheOnly records that Do asked neither the circuit breaker nor the rate limiter about the attempt, because it
// had Cache-Control: only-if-cached when Do looked, before Middleware and RequestLogHook. The cache then answers every
// hop of the attempt as it answers only-if-cached, never sending one on, even if the header was removed, or
// ContextWithoutCache or no-store added, since then, so that nothing reaches the network unasked. Only t, the Client's
// own cache, does so: another cache transport that a middleware sends a request through with the attempt's context
// answers it as it would any other.
func (r *attemptReport) markCacheOnly(t *cacheTransport) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.cacheOnly = t
}

// onlyFromCache reports whether t must answer the attempt alone (see markCacheOnly).
func (r *attemptReport) onlyFromCache(t *cacheTransport) bool {
	if r == nil || t == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.cacheOnly == t
}

func (r *attemptReport) servedOffline() {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.touched = true
	r.offline, r.masked, r.cached, r.resp, r.err, r.gatewayTimeout = true, false, true, nil, nil, false
	r.notModified = nil
}

// servedGatewayTimeout records that the cache answered a request with Cache-Control: only-if-cached, which it had no
// stored response for, with a 504 it built: like an offline answer, it reached no server, and Do must not retry it.
func (r *attemptReport) servedGatewayTimeout() {
	r.servedOffline()

	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.gatewayTimeout = true
}

// gatewayTimedOut reports whether the attempt's response is the cache's 504 for only-if-cached (see
// servedGatewayTimeout), which no retry would change.
func (r *attemptReport) gatewayTimedOut() bool {
	if r == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.gatewayTimeout
}

func (r *attemptReport) servedStale(resp *http.Response, err error) {
	if r == nil {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.touched = true
	r.offline, r.masked, r.cached, r.resp, r.err, r.gatewayTimeout = false, true, true, resp, err, false
	r.notModified = nil
}

// answeredOffline reports whether a cacheTransport answered the attempt from a stored entry, with no request on the
// network.
func (r *attemptReport) answeredOffline() bool {
	if r == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.touched && r.offline && r.cached && !r.network && r.requests == 0
}

// answeredFromStore reports whether a cacheTransport answered the attempt from a stored entry with no request of the
// attempt's own on the network, for AttemptInfo.Sent. Unlike answeredOffline, it ignores a background refresh a
// stale-while-revalidate answer started: that request is counted (requests) for the rate limiter only.
func (r *attemptReport) answeredFromStore() bool {
	if r == nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.touched && r.offline && r.cached && !r.network
}

// cacheAnswered reports whether resp, the answer to a request sent down the offline chain (see Client.sendOffline),
// is the cache's: if the request reached the cache with r in its context, r says so; if a middleware replaced the
// context, FromCache does, since nothing on that chain reaches the network. Neither trusts a header: a response a
// middleware builds, X-Cache: HIT or not, is not the cache's.
func (r *attemptReport) cacheAnswered(resp *http.Response) bool {
	r.mu.Lock()
	touched := r.touched
	r.mu.Unlock()

	if touched {
		return r.answeredOffline()
	}

	return FromCache(resp)
}

func (r *attemptReport) breakerOutcome(resp *http.Response, err error) (bresp *http.Response, berr error, masked bool) {
	if r == nil {
		return resp, err, false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	switch {
	case r.masked:
		return r.resp, r.err, true
	case r.offline && !r.network:
		return nil, errServedFromCache, false
	case r.notModified != nil:
		return r.notModified, nil, false
	}

	return resp, err, false
}
