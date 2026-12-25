// Package resilient provides an HTTP client that retries failed requests, with opt-in resilience, caching and security
// features. A Client from New sends Requests whose bodies can be replayed on every attempt (see NewRequest, FromRequest
// and DoRequest). It also has every method of *[http.Client], with the same signatures, so code can take either through
// the HTTPClient interface; StandardClient wraps it as an *[http.Client], and RoundTripper as an [http.RoundTripper], for
// code that needs those.
//
// # Retries
//
// Do and DoRequest retry connection errors, 429s and most 5xx responses (DefaultRetryPolicy, or Client.CheckRetry)
// with jittered exponential backoff (DefaultBackoff, or Client.Backoff), honouring Retry-After up to
// Client.RetryAfterMax. Client.Timeout bounds the whole call and Client.AttemptTimeout each attempt;
// Client.MaxResponseBodySize bounds the body. PrepareRetry, ErrorHandler, the log hooks and Request.SetResponseHandler,
// which lets reading a body be retried, customise the loop. Requests that aren't idempotent are retried, once they may
// have reached the server, only with an idempotency key (WithIdempotencyKeys) or WithRetryNonIdempotent, or, after a
// 429 alone, WithRetryRateLimited. The HTTP/1
// connection a retried 5xx came on is, on a best effort basis, not reused, so a retry doesn't go back to the same
// broken server behind a load balancer; that of the last 5xx may be, when its body is read whole for RetryError.Body
// (see DoRequest).
//
// # Resilience
//
// WithCircuitBreaker (HostCircuitBreaker) stops sending to a host that keeps failing; WithRetryBudget
// (WindowRetryBudget) caps retries as a share of traffic; WithRateLimiter (HeaderRateLimiter) paces requests by the
// quota a server reports in RateLimit-* and X-RateLimit-* headers and by Retry-After. With WithETagCache, a request the
// breaker or the limiter refuses is still answered from the cache when it holds a fresh entry or one stale-if-error or
// the request's max-stale allows. A breaker counts an attempt the caller's deadline cut off only with
// WithSlowCallThreshold, so the simplest way to have a hanging server open its circuit is a Client.AttemptTimeout below
// callers' deadlines.
//
// # Caching
//
// Caching is opt-in: without WithETagCache or NewCacheTransport, a Client ignores every cache mechanism: it stores and
// serves nothing, and Cache-Control, Age, Expires, ETag, Last-Modified, Vary and X-Cache change none of its behaviour.
// WithETagCache adds a private HTTP cache (RFC 9111) beneath the retry loop (NewCacheTransport): it stores responses of
// every status RFC 9111 allows (a 404 or a 301 as well as a 200), revalidates with ETag and Last-Modified, answers HEAD
// from stored GETs, and can serve fresh responses (WithFreshness, WithHeuristicFreshness), stale ones
// (WithStaleIfError, WithStaleWhileRevalidate, a request's max-stale), and share one request among concurrent callers
// (WithCoalescing). Entries live in a Cache: MemoryCache, DiskCache, RedisCache, or your own, with EncodeCachedResponse
// and DecodeCachedResponse for byte stores. FromCache and IsStale report only on responses that cache served, never on
// an X-Cache header from the network.
//
// Two rules decide whether a response that RFC 9111 lets a cache store is stored at all. First, it needs a validator
// (ETag or Last-Modified), because without WithFreshness the cache serves nothing it hasn't revalidated: a response
// with only Cache-Control: max-age or Expires is stored only with WithFreshness. Second, it is stored once its body has
// been read to the end (or, with a Content-Length, up to that length): a caller that checks the status and closes the
// body early leaves nothing cached.
//
// # Security
//
// Credentials (Authorization, Cookie, API-key headers and those named in Client.SensitiveHeaders) don't follow a
// redirect that leaves the first request's domain, and Client.RedirectPolicy (such as DenyPrivateRedirects) can refuse
// redirects. WithSSRFGuard refuses connections to loopback, private, link-local and other non-public addresses, checked
// after DNS resolution, so redirects and retries are covered too. WithProxy and WithProxyURL set a proxy.
//
// # Requests and middleware
//
// WithBaseURL resolves relative URLs. BearerAuth adds tokens from a TokenSource such as CachedTokenSource, refreshing
// on a 401. DoJSON, JSON and NewJSONRequest encode and decode JSON bodies and turn non-2xx responses into an *HTTPError.
// Middleware wraps the sending of each attempt with ordinary [http.RoundTripper] wrappers.
package resilient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PassthroughErrorHandler is an ErrorHandler that returns the last attempt's response and error unchanged, so when
// retries run out on status codes alone the caller gets the final response (body open) and a nil error.
func PassthroughErrorHandler(resp *http.Response, err error, _ int) (*http.Response, error) {
	return resp, err
}

// Client is an HTTP client that retries failed requests. The zero value is usable: nil fields fall back to defaults,
// and numeric fields are used as is (so a zero-value Client makes a single attempt with no wait, no time limit and no
// response size limit). Use New for a Client with limits.
type Client struct {
	HTTPClient *http.Client
	// Logger receives the Client's log output; nil disables logging.
	Logger *slog.Logger

	RetryWaitMin time.Duration
	RetryWaitMax time.Duration
	RetryMax     int

	RequestLogHook  RequestLogHook
	ResponseLogHook ResponseLogHook
	CheckRetry      CheckRetry
	Backoff         Backoff
	ErrorHandler    ErrorHandler
	PrepareRetry    PrepareRetry

	// AttemptHook, if set, is called after every attempt, including the last and those CircuitBreaker or RateLimiter
	// refused, exactly once each (see AttemptInfo).
	AttemptHook AttemptHook

	// RetryNonIdempotent allows retrying requests whose method is not idempotent (e.g. POST, PATCH) and that carry no
	// Idempotency-Key or X-Idempotency-Key header. Such retries can repeat side effects. Without it, such a request is
	// still retried after an attempt that never reached a server (see AttemptInfo.Sent), such as a refused dial.
	RetryNonIdempotent bool

	// RetryRateLimited allows retrying a request whose method is not idempotent and that carries no idempotency key
	// when the server answered it with 429 Too Many Requests, a status that says the request was refused before it was
	// processed. Nothing in HTTP guarantees that, so set it only for servers that rate limit before they act; a
	// server that answers 429 after a side effect has that side effect repeated. Unlike RetryNonIdempotent it does not
	// allow a retry after any other status, a failed connection or a ResponseHandlerFunc's error, where the request
	// may have been processed. CheckRetry still decides whether a 429 is retried at all.
	RetryRateLimited bool

	// RoundTripperLastResponse makes RoundTripper, and so StandardClient, return the last attempt's response, body
	// open, with a nil error whenever the retries end on a response: when they run out, when a Retry-After exceeds
	// RetryAfterMax, when the next retry would start after the deadline, or when the RetryBudget refuses one. That is
	// what an [http.Transport] would return, so code that reads error bodies from an *[http.Client], such as an API
	// client that builds its own error from a 429 or a 5xx, still sees them. Do and DoRequest are not affected: they
	// return a *RetryError. An ErrorHandler, when set, is called instead.
	RoundTripperLastResponse bool

	// RetryAfterMax is the longest Retry-After (on a 429 or 503) that Do will wait out. When a server asks for longer,
	// Do stops retrying and returns a *RetryError wrapping ErrRetryAfterTooLong (or calls ErrorHandler). 0 means
	// DefaultRetryAfterMax; a negative value means no limit.
	RetryAfterMax time.Duration

	// Timeout limits the whole exchange: every attempt, the waits between them and reading the returned response body,
	// like http.Client.Timeout. Errors wrap context.DeadlineExceeded. 0 means no limit. New sets DefaultTimeout. A 101
	// response's connection belongs to the caller, so the limit ends when its headers arrive. When the wait before a
	// retry would end at or past this deadline, or the context's, Do gives up at once with a RetryError holding the last
	// response, as when retries run out, rather than wait for the deadline.
	Timeout time.Duration

	// AttemptTimeout limits each attempt until its response headers arrive; an attempt that exceeds it fails with an
	// error wrapping ErrAttemptTimeout and context.DeadlineExceeded, whose Timeout method reports true (as net/http's
	// timeouts do), and is retried like any transient error. If it fires before the request was sent (while
	// middleware such as BearerAuth ran), the error also wraps ErrRequestNotSent. It does not limit reading the
	// returned body (use Timeout). 0 means no limit. New sets DefaultAttemptTimeout.
	//
	// An attempt AttemptTimeout ends counts as a failure for CircuitBreaker, but one the caller's own deadline ends is
	// ignored by HostCircuitBreaker (unless WithSlowCallThreshold says otherwise). So an AttemptTimeout below callers'
	// deadlines is the simplest way to have a server that hangs open its circuit.
	AttemptTimeout time.Duration

	// RetryBudget, if set, must allow every retry (see WindowRetryBudget). When it refuses, Do gives up as if retries
	// were exhausted, with an error wrapping ErrRetryBudgetExhausted.
	RetryBudget RetryBudget

	// CircuitBreaker, if set, is asked before every attempt, ahead of RateLimiter, and told each attempt's result (see
	// HostCircuitBreaker). The request Allow gets carries the caller's context, not the one Timeout derives from it, so
	// a breaker can tell the caller giving up (ignored by HostCircuitBreaker) from Timeout cutting an attempt short (a
	// failure, like AttemptTimeout). With WithETagCache, an answer the cache gave without the network is reported as
	// not sent, and a stale-if-error answer as the failure it hid (see CircuitBreaker). Results are attributed to the
	// requested host, even when HTTPClient followed a redirect elsewhere. When it refuses, Do stops without sending,
	// with an error wrapping its error (e.g. ErrCircuitOpen), and no rate-limit unit is spent. When RateLimiter refuses
	// an attempt the breaker allowed, the breaker is told it was not sent (an error wrapping ErrRequestNotSent), which
	// frees a half-open probe slot.
	//
	// The request Allow gets also carries the attempt's timing, which HostCircuitBreaker's WithSlowCallThreshold reads.
	// Without that option, an attempt the caller's deadline cuts off is ignored, so a server that hangs never opens its
	// circuit while callers' deadlines are shorter than AttemptTimeout: the simplest way to get the breaker's protection
	// is an AttemptTimeout below them.
	//
	// With WithETagCache, a request the breaker refuses is answered from the cache when it can be without the network
	// (see WithETagCache); the breaker is not told about such an answer, and no rate-limit unit is spent on it.
	CircuitBreaker CircuitBreaker

	// RateLimiter, if set, is waited on before every attempt, once CircuitBreaker has allowed it, and updated with
	// every response (see HeaderRateLimiter). When it refuses, Do stops without sending, with an error wrapping its
	// error (e.g. ErrRateLimited). A *HeaderRateLimiter is not charged for attempts that never reach the server, such
	// as those the ETag cache answers alone; any other RateLimiter, including one that wraps a *HeaderRateLimiter, is
	// waited on and updated for every attempt, cache hits included.
	//
	// With WithETagCache, a request the limiter refuses (an error from Wait, such as ErrRateLimited, while the request's
	// context is live) is answered from the cache when it can be without the network (see WithETagCache); the limiter
	// is neither charged nor updated for it, and a breaker that allowed the attempt is told it was not sent, as for any
	// refusal.
	RateLimiter RateLimiter

	// IdempotencyKeys, if set, makes Do add idempotency keys to requests (see WithIdempotencyKeys).
	IdempotencyKeys *IdempotencyKeys

	// BaseURL, if set, resolves request URLs that have no scheme and host (RFC 3986, with the base path treated as a
	// directory: base "https://h/v1" + "users/1" → "https://h/v1/users/1"; "/users" → "https://h/users"). A query on
	// BaseURL is added to every resolved URL, except for parameters the request sets itself: base "https://h/v1?v=2&k=a"
	// + "users?v=3" → "https://h/v1/users?v=3&k=a". Through
	// StandardClient it resolves relative URLs too, but the outer http.Client's Jar and CheckRedirect only see the
	// unresolved URL, so prefer absolute URLs there.
	BaseURL string

	// Header holds default headers added to every request that doesn't set them itself. See SensitiveHeaders for what
	// a redirect doesn't carry.
	Header http.Header

	// SensitiveHeaders names headers, beyond the built-in Authorization, Www-Authenticate, Cookie, Cookie2,
	// Proxy-Authorization, Proxy-Authenticate, X-Api-Key, Api-Key and X-Auth-Token, that a redirect hop doesn't carry
	// once the chain has left the first request's domain and its subdomains, given up TLS, or changed port (moving from
	// http to https on the default ports is fine). This is stricter than net/http, which looks only at the domain and a
	// short list of names. Referer is dropped once the chain leaves the first request's exact origin. A value the
	// HTTPClient's or StandardClient's CheckRedirect sets on a hop is sent.
	SensitiveHeaders []string

	// RedirectPolicy, if set, is asked before every redirect is followed, with the request about to be sent and the
	// requests before it, first request first. When it returns an error, the redirect isn't followed and the request
	// fails, without retrying, with an error wrapping ErrRedirectBlocked and the policy's error, except that for
	// [http.ErrUseLastResponse] the redirect itself is returned, as from CheckRedirect (through StandardClient, which
	// follows redirects itself, it fails as for any other error; set CheckRedirect there). See WithoutRedirects and
	// DenyPrivateRedirects. Redirects are followed even without a policy, so a client that fetches untrusted URLs needs
	// WithSSRFGuard, which also covers first requests.
	RedirectPolicy func(req *http.Request, via []*http.Request) error

	// MaxResponseBodySize, if > 0, limits the body of any response Do returns, including one an ErrorHandler returns
	// with an error: a larger Content-Length fails Do with an error wrapping ErrBodyTooLarge, with no response and no
	// retry; if an ErrorHandler returned that response with an error of its own, Do returns the handler's error
	// unchanged instead, still without the response. Otherwise reads past the limit fail with an error wrapping
	// ErrBodyTooLarge. <= 0 means no limit. New sets DefaultMaxResponseBodySize. It applies to the decoded body, and not
	// to a 101 response's connection.
	MaxResponseBodySize int64

	// Middleware wraps the sending of every attempt, first outermost (see Middleware and BearerAuth). The chain is
	// built once, on first use, and shared by all requests, so every middleware must be safe for concurrent use. To
	// change it, assign a new slice (WithMiddleware and append both do): replacing an element in place is not noticed.
	// StandardClient redirect hops that may not carry credentials (see SensitiveHeaders) skip it.
	Middleware []Middleware

	// set by WithETagCache; installed by New.
	etag *etagConfig

	// set by WithSSRFGuard; installed by New.
	ssrf *ssrfConfig

	// set by WithProxy and WithProxyURL; installed by New.
	proxy *proxyConfig

	// set by WithTLSClientConfig; installed by New.
	tls *tlsConfig

	// the HTTPClient's transport before New installed the above, and after; nil if it installed none. See Clone.
	baseTransport, installedTransport http.RoundTripper

	// fails every request.
	configErr error

	// fails every request: the TLS config couldn't be installed.
	tlsErr error

	// serialises building the chains.
	chainMu sync.Mutex

	// Middleware chain, built on first use.
	chain atomic.Pointer[builtChain]

	// Middleware chain ending in the cache's offline answer (see sendOffline).
	offlineChain atomic.Pointer[builtChain]
}

// WithHTTPClient sets Client.HTTPClient, the client each attempt is sent with.
func WithHTTPClient(hc *http.Client) Option { return func(c *Client) { c.HTTPClient = hc } }

// WithLogger sets Client.Logger; nil disables logging.
func WithLogger(l *slog.Logger) Option { return func(c *Client) { c.Logger = l } }

// WithRetryMax sets Client.RetryMax, the most retries after the first attempt.
func WithRetryMax(n int) Option { return func(c *Client) { c.RetryMax = n } }

// WithCheckRetry sets Client.CheckRetry; nil means DefaultRetryPolicy.
func WithCheckRetry(f CheckRetry) Option { return func(c *Client) { c.CheckRetry = f } }

// WithBackoff sets Client.Backoff; nil means DefaultBackoff.
func WithBackoff(f Backoff) Option { return func(c *Client) { c.Backoff = f } }

// WithErrorHandler sets Client.ErrorHandler, called when retries are exhausted (see PassthroughErrorHandler).
func WithErrorHandler(f ErrorHandler) Option { return func(c *Client) { c.ErrorHandler = f } }

// WithPrepareRetry sets Client.PrepareRetry, called before every retry.
func WithPrepareRetry(f PrepareRetry) Option { return func(c *Client) { c.PrepareRetry = f } }

// WithRequestLogHook sets Client.RequestLogHook, called before every attempt.
func WithRequestLogHook(f RequestLogHook) Option { return func(c *Client) { c.RequestLogHook = f } }

// WithResponseLogHook sets Client.ResponseLogHook, called after every attempt that got a response.
func WithResponseLogHook(f ResponseLogHook) Option { return func(c *Client) { c.ResponseLogHook = f } }

// WithAttemptHook sets Client.AttemptHook, called after every attempt. To keep a hook already set, call it from f.
func WithAttemptHook(f AttemptHook) Option { return func(c *Client) { c.AttemptHook = f } }

// WithRetryNonIdempotent sets Client.RetryNonIdempotent.
func WithRetryNonIdempotent(b bool) Option { return func(c *Client) { c.RetryNonIdempotent = b } }

// WithRetryRateLimited sets Client.RetryRateLimited.
func WithRetryRateLimited(b bool) Option { return func(c *Client) { c.RetryRateLimited = b } }

// WithRoundTripperLastResponse sets Client.RoundTripperLastResponse.
func WithRoundTripperLastResponse(b bool) Option {
	return func(c *Client) { c.RoundTripperLastResponse = b }
}

// WithRetryAfterMax sets Client.RetryAfterMax.
func WithRetryAfterMax(d time.Duration) Option { return func(c *Client) { c.RetryAfterMax = d } }

// WithTimeout sets Client.Timeout.
func WithTimeout(d time.Duration) Option { return func(c *Client) { c.Timeout = d } }

// WithAttemptTimeout sets Client.AttemptTimeout.
func WithAttemptTimeout(d time.Duration) Option { return func(c *Client) { c.AttemptTimeout = d } }

// WithRetryBudget sets Client.RetryBudget; nil disables it.
func WithRetryBudget(b RetryBudget) Option { return func(c *Client) { c.RetryBudget = b } }

// WithCircuitBreaker sets Client.CircuitBreaker; nil disables it.
func WithCircuitBreaker(cb CircuitBreaker) Option { return func(c *Client) { c.CircuitBreaker = cb } }

// WithRateLimiter sets Client.RateLimiter; nil disables it.
func WithRateLimiter(rl RateLimiter) Option { return func(c *Client) { c.RateLimiter = rl } }

// WithRetryWait sets the minimum and maximum wait between attempts.
func WithRetryWait(min, max time.Duration) Option {
	return func(c *Client) { c.RetryWaitMin, c.RetryWaitMax = min, max }
}

// WithETagCache enables transparent revalidation: GET responses with a validator (ETag or Last-Modified) are stored in
// cache, later GETs send If-None-Match or If-Modified-Since, and a 304 is returned to the caller as the stored response
// (see FromCache), with its stored status, carrying the 304's Set-Cookie for the cookie jar. That is a 200, or any
// other status RFC 9111 lets a cache store, such as a 404 or a 301 (see NewCacheTransport); a HEAD is answered from the
// stored GET. A response with no validator is stored only with WithFreshness, and only while its Cache-Control max-age
// or Expires gives it a lifetime: without WithFreshness the cache serves nothing it hasn't revalidated, so it has no
// use for one. Set-Cookie is never stored, so fresh or stale responses served without the network carry none, and a
// response that carries it is not stored at all. A response is stored once its body has been read (see
// NewCacheTransport): one of unknown length, such as a chunked or transparently decompressed body, only when read to
// [io.EOF], so closing it after decoding one JSON value with [json.Decoder] leaves it unstored (DoJSON reads to the end).
// The cache sits beneath the retry loop, so every attempt revalidates. A response CheckRetry or a response handler
// rejects is not stored as Do drains or reads its body, so a response CheckRetry retries is never stored, not even the
// last one, returned through ErrorHandler (PassthroughErrorHandler, say) or read for RetryError.Body; but a body a
// response handler read to the end before rejecting it is stored already. Either way, the attempts after it are never
// answered by a fresh entry (or by max-stale or stale-while-revalidate) without asking the origin, as if they had
// Cache-Control: no-cache, though stale-if-error still applies: so a retry never gets the stored answer it retries,
// such as a 503 with max-age, or a 501 that a custom CheckRetry retries, without the origin confirming it. Once a 2xx
// has been rejected, the remaining attempts also neither use a stored entry nor send its validators: the next one
// removes the entry and they fetch from the origin, and a new response is stored in its place; if they all fail, the
// cache is left without the rejected entry. A cache answer built without the network is not reported to the circuit
// breaker (it reached no server); one revalidated by a 304 is reported as the response built from the entry, except a
// stored 5xx, which is reported as the 304, so that it never counts as a failure of its own (see CircuitBreaker). It is
// installed after all other options, wrapping a copy of the configured HTTPClient's transport. The Client's Logger is
// used unless WithCacheLogger is given. GETs and HEADs with a body skip the cache. Add credentials with Middleware,
// which runs above the cache, not in the HTTPClient's transport: the cache can't key on what that transport adds, so
// when it sees the transport change a request's key it logs a warning and turns itself off (see NewCacheTransport). A
// nil cache disables caching, including one enabled by an earlier WithETagCache.
//
// When Client.CircuitBreaker or Client.RateLimiter refuses an attempt of a GET or HEAD without a body (while the
// request's context is live, and unless an earlier attempt's answer was rejected as above), the cache is asked for an
// answer it can give without the network: a fresh entry (with WithFreshness), marked X-Cache: HIT, or a stale one
// within its stale-if-error window (with WithStaleIfError) or the request's max-stale (with WithFreshness), marked
// X-Cache: STALE, honouring the request's no-cache, no-store, max-age and min-fresh, the entry's must-revalidate, Vary
// and Range as an ordinary lookup does. If it has one, Do returns it, once CheckRetry and the response handler have
// accepted it, in place of the refusal; otherwise it returns the refusal's error as usual. The request goes through
// Middleware, as any attempt does, so the entry is looked up under the same identity (BearerAuth may fetch a token for
// it), but never past the cache: that chain of Middleware ends in the cache's lookup, not in the HTTPClient, so nothing
// beneath the cache, such as WithCoalescing, the proxy, the SSRF guard or the HTTPClient's transport, sees it, whatever
// a middleware does with the request (even sending it on with a context of its own), and no revalidation or
// stale-while-revalidate refresh starts. The breaker and the rate limiter are not told about it. This needs the cache
// to be the HTTPClient's transport, as New installs it: if HTTPClient is replaced, refusals are returned as before.
//
// A request with Cache-Control: only-if-cached never reaches the network (see NewCacheTransport), so neither the
// breaker nor the rate limiter is asked about it, or told of its answer, and its answer, a stored entry (a 503 with
// max-age, say) or the cache's 504, is never retried, since a retry would get it again. The header is read before
// Middleware and RequestLogHook run, and what Do decided holds for the whole attempt: if a middleware or RequestLogHook
// removes the header, adds no-store or ContextWithoutCache, or sends the request again without it, the cache still
// answers it as only-if-cached, with the 504 wherever it would have sent it on, so it never reaches the network
// unasked. Do tells the cache through the request's context, so a middleware that sends the request on with a context
// not derived from it can still send it to the network unasked.
//
// A successful unsafe request invalidates every entry stored for its URL's path, with any query, and for the paths of
// the same-origin URLs of its Location and Content-Location, whatever request headers, such as Accept and
// Authorization, each was stored under (see NewCacheTransport); Client.PurgeCache does the same for any URL.
//
// Without WithETagCache (or a NewCacheTransport in the HTTPClient's transport) nothing is cached, and nothing acts on a
// response's cache headers: FromCache and IsStale are false, and the circuit breaker, the rate limiter and
// AttemptInfo.FromCache take every response as the server's, even one an upstream proxy marked X-Cache: HIT, whose
// header reaches the caller untouched.
func WithETagCache(cache Cache, opts ...CacheOption) Option {
	return func(c *Client) {
		if cache == nil {
			c.etag = nil
			return
		}

		c.etag = &etagConfig{cache: cache, opts: opts}
	}
}

func (c *Client) installETagCache() {
	var hc http.Client
	if c.HTTPClient != nil {
		hc = *c.HTTPClient
	}

	opts := c.etag.opts
	if c.Logger != nil {
		opts = append([]CacheOption{WithCacheLogger(c.Logger)}, opts...)
	}

	hc.Transport = NewCacheTransport(hc.Transport, c.etag.cache, opts...)
	c.HTTPClient = &hc
}

// New returns a Client with defaults (4 retries, 1s–30s exponential backoff, DefaultRetryPolicy, DefaultTimeout,
// DefaultAttemptTimeout, DefaultMaxResponseBodySize) and its own pooled transport, then applies opts. Long-lived streams
// and large downloads need WithTimeout(0) and WithMaxResponseBodySize(0) or larger values.
//
// The transport is a clone of [http.DefaultTransport], or a transport with net/http's default settings if
// [http.DefaultTransport] has been replaced by something other than a *[http.Transport] (httpmock, gock, an otelhttp
// wrapper, a *RoundTripper). New never sends through a replaced DefaultTransport; to do so, use
// WithHTTPClient(http.DefaultClient), which looks up [http.DefaultTransport] on every request.
func New(opts ...Option) *Client {
	c := &Client{
		HTTPClient:    newHTTPClient(),
		RetryWaitMin:  defaultRetryWaitMin,
		RetryWaitMax:  defaultRetryWaitMax,
		RetryMax:      defaultRetryMax,
		CheckRetry:    DefaultRetryPolicy,
		Backoff:       DefaultBackoff,
		RetryAfterMax: DefaultRetryAfterMax,

		Timeout:             DefaultTimeout,
		AttemptTimeout:      DefaultAttemptTimeout,
		MaxResponseBodySize: DefaultMaxResponseBodySize,
	}
	for _, opt := range opts {
		opt(c)
	}

	c.install()

	return c
}

// install installs the TLS config, the proxy, the SSRF guard and the ETag cache that options configured, in that order, each on a copy
// of the HTTPClient's transport, recording the transport they started from and the one they ended with for Clone.
func (c *Client) install() {
	c.baseTransport, c.installedTransport = nil, nil
	if c.tls == nil && c.proxy == nil && c.ssrf == nil && c.etag == nil {
		return
	}

	if c.HTTPClient == nil {
		c.HTTPClient = newHTTPClient()
	}

	base := c.HTTPClient.Transport

	if c.tls != nil {
		c.installTLS()
	}

	if c.proxy != nil {
		c.installProxy()
	}

	if c.ssrf != nil {
		c.installSSRFGuard()
	}

	if c.etag != nil {
		c.installETagCache()
	}

	c.baseTransport, c.installedTransport = base, c.HTTPClient.Transport
}

func newHTTPClient() *http.Client {
	if t, ok := http.DefaultTransport.(*http.Transport); ok && t != nil {
		return &http.Client{Transport: t.Clone()}
	}

	return &http.Client{Transport: newDefaultTransport()}
}

func newDefaultTransport() *http.Transport {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}

	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// DoRequest sends req, retrying according to CheckRetry and Backoff. On success the caller must close the response
// body. Apart from what an ErrorHandler returns, a non-nil error is never accompanied by a response. When retries are
// exhausted it returns a nil response and a *RetryError, unless ErrorHandler is set (a RoundTripper can return the
// last response instead: see Client.RoundTripperLastResponse). Cancellation after the first
// attempt also yields a *RetryError; cancellation during the first, or an AttemptTimeout that ends it without a retry,
// yields an error naming the request (the transport's *[url.Error], as [http.Client] returns, or one like it, with the
// URL's password shown as "***"). Either wraps the context's error, or ErrAttemptTimeout. Callers must close every
// response body they get, or read it to the end: until then it holds its attempt's resources, including, even with
// Timeout 0, a context derived from the request's.
//
// When DoRequest disposes of a 5xx response itself (before a retry, or when retries run out without an ErrorHandler),
// it cancels that attempt's context before closing the body unread, so that net/http's HTTP/1 transport closes the
// connection it came on, which may lead to a broken server behind a load balancer, instead of reusing it: each retry
// gets a fresh connection, and connections to other hosts stay warm. Other bodies are drained, keeping their
// connections. A body handed to the caller, such as that of the response an ErrorHandler returns, is the caller's to
// drain or close, which keeps its connection. A 5xx that arrives without a body (Content-Length: 0) has already given
// its connection back to the transport, and on HTTP/2 the cancellation only resets the response's stream: the
// connection, which other requests share, stays in use. With WithCoalescing, the connection is dropped only if no other
// caller sharing the request is still reading its body. Dropping the connection is best effort: when the cancellation
// and the close are both ready, net/http picks one at random, and rarely (about once in a few thousand 5xx's) the
// connection is still reused.
//
// When retries run out on a response without an ErrorHandler, the first bytes of its body, at most 64 KiB or
// MaxResponseBodySize if that is smaller, are read for the *RetryError (see RetryError.Body) before it is disposed of
// as above. The read ends at the earliest of the call's context, what is left of the last attempt's AttemptTimeout
// and, with no AttemptTimeout, 2 seconds; a body cut short is kept as far as it was read. This is a plain read: a body
// that fits the limit is read to its end, which on HTTP/1 hands its connection back to the transport, so the
// connection of such a last 5xx may be reused. The connection of a body over the limit, like those of the 5xx's that
// were retried, is still dropped.
func (c *Client) DoRequest(req *Request) (*http.Response, error) {
	return c.do(req, c.followingClient(c.httpClient()))
}

// Do sends req, with the signature of [http.Client.Do], retrying it as DoRequest does: it is DoRequest with
// FromRequest(req). req's context is the call's context, and req itself is not modified. As with [http.Client.Do], req's
// body, if any, is closed, even on an error; it is replayed on retries through req.GetBody when that is set (as
// [http.NewRequest] sets it for a *[bytes.Buffer], *[bytes.Reader] or *[strings.Reader]), and is otherwise read into memory
// first. Redirects are followed as DoRequest follows them.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	r, err := FromRequest(req)
	if err != nil {
		return nil, err
	}

	return c.DoRequest(r)
}

// CloseIdleConnections closes the HTTPClient's connections that aren't in use, if its transport supports that. Do
// never calls it: it drops only the connections that 5xx responses came on (see DoRequest).
func (c *Client) CloseIdleConnections() { c.httpClient().CloseIdleConnections() }

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}

	return sharedHTTPClient()
}

func (c *Client) do(req *Request, httpClient *http.Client) (*http.Response, error) {
	req, err := c.prepare(req)
	if err != nil {
		return nil, err
	}

	req = c.withIdempotencyKey(req)
	callerCtx := req.Context()
	cancelTimeout := context.CancelFunc(func() {})

	if c.Timeout > 0 {
		var ctx context.Context

		ctx, cancelTimeout = context.WithTimeout(req.Context(), c.Timeout)
		req = req.WithContext(ctx)
	}

	resp, attempt, err := c.retry(req, callerCtx, httpClient)
	resp, err = c.limitResult(resp, err)

	release := func() {
		attempt.release()
		cancelTimeout()
	}
	if resp == nil || resp.Body == nil || resp.StatusCode == http.StatusSwitchingProtocols {
		// The connection of a 101 is the caller's, and its Body must stay writable.
		release()
		return resp, err
	}
	// Timeout keeps bounding the body read; release the contexts once the caller is done with it.
	resp.Body = &releaseOnCloseBody{ReadCloser: resp.Body, release: release}

	return resp, err
}

// limitResult applies MaxResponseBodySize to the response Do returns (a no-op if retry limited it for the handler),
// including one an ErrorHandler returns with an error. A response whose Content-Length is over the limit is dropped
// (limitBody drains and closes it); the ErrorHandler's error, if any, is then returned unchanged, so that callers can
// still compare it, and otherwise the limit's.
func (c *Client) limitResult(resp *http.Response, err error) (*http.Response, error) {
	lresp, lerr := c.limitBody(resp)
	if lerr != nil && err == nil {
		err = lerr
	}

	return lresp, err
}

//nolint:gocyclo
func (c *Client) retry(req *Request, callerCtx context.Context, httpClient *http.Client) (resp *http.Response, live *attemptTimer, err error) {
	defer func() {
		if resp == nil {
			live.release()
		}
	}()

	checkRetry := c.CheckRetry
	if checkRetry == nil {
		checkRetry = DefaultRetryPolicy
	}

	backoff := c.Backoff
	if backoff == nil {
		backoff = DefaultBackoff
	}

	logger := c.Logger
	if logger == nil {
		logger = discardLogger
	}

	ctx := req.Context()
	redacted := req.URL.Redacted()

	var (
		attempt    int
		lastStatus int  // status of the most recent response, kept after its body is drained.
		reload     bool // a 2xx was rejected: later attempts must not be answered by the cache.
		revalidate bool // a response was rejected: later attempts must not be answered by a fresh entry.
	)

	if c.RetryBudget != nil {
		c.RetryBudget.Request()
	}
	// describe gives a first attempt's error that says nothing of the request (a bare context error, or an
	// AttemptTimeout) the method and URL, as http.Client's *url.Error does, which keeps errors.Is and Timeout working.
	// Later attempts' errors are described by a RetryError.
	describe := func(err error) error {
		if _, ok := err.(*attemptTimeoutError); ok || err == context.Canceled || err == context.DeadlineExceeded {
			return &url.Error{Op: urlErrorOp(req.Method), URL: urlErrorURL(req.URL), Err: err}
		}

		return err
	}
	// stop reports an error that ended the sequence before attempt was sent.
	stop := func(serr error) error {
		logger.ErrorContext(ctx, "request not sent", "method", req.Method, "url", redacted, "attempt", attempt, "error", serr)

		if attempt == 0 {
			return describe(serr)
		}

		return &RetryError{Method: req.Method, URL: redacted, Attempts: attempt, StatusCode: lastStatus, Err: serr}
	}
	// judge decides whether to retry after an attempt, and returns the error that stands for it. final marks an answer
	// no retry would change: the cache's 504 for only-if-cached.
	judge := func(resp *http.Response, err error, sent, final bool) (bool, error) {
		var (
			shouldRetry bool
			checkErr    error
		)

		if !errors.Is(err, ErrSSRFBlocked) { // the same address would be refused again.
			shouldRetry, checkErr = checkRetry(ctx, resp, err)
		}

		// A 429 says the server refused the request unprocessed, which RetryRateLimited takes at its word. A handler's
		// error (err) on an accepted 429 does not count: the handler has consumed the response.
		refused := c.RetryRateLimited && err == nil && resp != nil && resp.StatusCode == http.StatusTooManyRequests

		if shouldRetry && (final || !c.RetryNonIdempotent && !refused && !c.retrySafe(req.Request) && sent) {
			shouldRetry = false
		}

		switch {
		case checkErr == nil:
		case attempt == 0 && err != nil && errors.Is(err, checkErr):
			// Keep the transport's error, such as a *url.Error wrapping the context's, which names the request.
		case attempt == 0:
			err = describe(checkErr)
		default:
			err = checkErr
		}

		if err != nil {
			// Attempts that will be retried are warnings; only the failure returned to the caller is an error.
			willRetry := shouldRetry && attempt < c.RetryMax

			level := slog.LevelError
			if willRetry {
				level = slog.LevelWarn
			}

			logger.Log(ctx, level, "request failed", "method", req.Method, "url", redacted, "attempt", attempt, "will_retry", willRetry, "error", err)
		}

		return shouldRetry, err
	}
	// offline answers an attempt that the breaker or the rate limiter refused (refusal) from the ETag cache alone, if
	// it can (see WithETagCache). The request goes through Middleware, so that it adds what entries are keyed on, to a
	// chain that ends in the cache's offline answer instead of the HTTPClient (see sendOffline): the cache answers it
	// from a stored entry or fails it, and nothing can send it on. That needs the cache to be the HTTPClient's
	// transport. The answer is accepted as an attempt's would be, by CheckRetry and the response handler, and nobody
	// is told about it: it reached no server.
	_, cacheBelow := httpClient.Transport.(*cacheTransport)
	offline := func(areq *http.Request, refusal error) (*http.Response, *attemptTimer, bool) {
		if !cacheBelow || reload || ctx.Err() != nil || areq.Method != http.MethodGet && areq.Method != http.MethodHead ||
			areq.Body != nil && areq.Body != http.NoBody {
			return nil, nil, false
		}

		rep := &attemptReport{}
		oreq, t := c.startAttempt(areq.WithContext(withAttemptReport(areq.Context(), rep)))
		resp, err := c.sendOffline(httpClient, oreq, req.bare)

		ok := t.headersArrived() && err == nil && resp != nil && rep.cacheAnswered(resp)
		if ok {
			// The cache's 504 for only-if-cached is final, as an attempt's is (see judge).
			retry, cerr := checkRetry(ctx, resp, nil)
			ok = (!retry || rep.gatewayTimedOut()) && cerr == nil
		}

		if ok && req.handler != nil {
			if resp, err = c.limitBody(resp); err != nil {
				ok = false // limitBody closed it.
			} else {
				ok = req.handler(resp) == nil
			}
		}

		if !ok {
			if resp != nil {
				drainBody(resp.Body)
			}

			t.release()

			return nil, nil, false
		}

		logger.InfoContext(ctx, "request refused; served from cache", "method", req.Method, "url", redacted,
			"attempt", attempt, "cache", cacheServedStatus(resp), "refusal", refusal)

		return resp, t, true
	}
	// refused tells AttemptHook about an attempt that was never sent (Sent is false): refusal is the error that stopped
	// it, unless the cache answered it with resp.
	refused := func(areq *http.Request, resp *http.Response, refusal error) {
		if c.AttemptHook == nil {
			return
		}

		info := AttemptInfo{Request: areq, Attempt: attempt, Err: refusal}
		if resp != nil {
			info.StatusCode, info.FromCache, info.Err = resp.StatusCode, true, nil
		}

		c.AttemptHook(ctx, info)
	}
	// breakerDone and settle hold what an attempt took from the breaker and the rate limiter until its outcome is
	// known. Each is cleared once called, so they are set here only when a panic (in a hook, a middleware or the
	// transport) unwinds an attempt: that attempt then releases them as one never sent, so neither a half-open probe
	// slot nor a reservation leaks.
	var (
		breakerDone func(*http.Response, error)
		settle      func(answered *http.Request, resp *http.Response, sent bool)
	)

	defer func() {
		if breakerDone != nil {
			breakerDone(nil, fmt.Errorf("%w: the attempt panicked", ErrRequestNotSent))
		}

		if settle != nil {
			settle(req.Request, nil, false)
		}
	}()

	for attempt = 0; ; attempt++ {
		// Each attempt sends its own copy of req, so nothing an attempt changes (Jar cookies, PrepareRetry) reaches the
		// next one or the caller.
		areq, aerr := req.attempt()
		if aerr != nil {
			refused(req.Request, nil, aerr)
			return nil, nil, aerr
		}

		areq = areq.WithContext(context.WithValue(areq.Context(), attemptNumberKey{}, attempt))
		if reload {
			areq = areq.WithContext(withCacheReload(areq.Context()))
		}

		if revalidate {
			areq = areq.WithContext(withCacheValidation(areq.Context()))
		}

		if attempt > 0 && c.PrepareRetry != nil {
			if perr := c.PrepareRetry(areq); perr != nil {
				closeBody(areq)
				refused(areq, nil, perr)

				return nil, nil, perr
			}
		}
		// The breaker is told what happened with the server, and the reservation settled by it, which the cache beneath
		// the loop reports (see attemptReport); the report also says whether the cache built the response, and when the
		// attempt was written to the server, for WithSlowCallThreshold.
		rep := &attemptReport{}
		areq = areq.WithContext(withAttemptReport(areq.Context(), rep))
		// The breaker goes first so a request it refuses spends no rate-limit unit. It sees the caller's context, not
		// Timeout's: only the caller's cancellation is ignored, while an attempt Timeout kills counts, like one
		// AttemptTimeout kills.
		// A request with only-if-cached that reaches the cache never reaches the network (the cache answers it or
		// builds a 504), so neither the breaker nor the rate limiter is asked about it, or told of its answer.
		// The decision holds for the whole attempt: the cache answers it alone even if Middleware or RequestLogHook
		// removes the header (see attemptReport.markCacheOnly).
		cacheOnly := cacheBelow && httpClient.Transport.(*cacheTransport).answersOffline(areq)
		if cacheOnly {
			rep.markCacheOnly(httpClient.Transport.(*cacheTransport))
		}

		if c.CircuitBreaker != nil && !cacheOnly {
			allowReq := areq
			if c.Timeout > 0 {
				allowReq = areq.WithContext(withAttemptReport(callerCtx, rep))
			}

			done, berr := c.CircuitBreaker.Allow(allowReq)
			if berr != nil {
				if resp, live, ok := offline(areq, berr); ok {
					refused(areq, resp, nil)
					return resp, live, nil
				}

				closeBody(areq)
				refused(areq, nil, berr)

				return nil, nil, stop(berr)
			}

			breakerDone = done
		}
		// A *HeaderRateLimiter (exactly: not a wrapper, whose Wait and Update must run) takes a reservation that settle
		// hands back if the attempt never reaches the server; any other limiter is waited on.
		if c.RateLimiter != nil && !cacheOnly {
			var werr error

			if hl, ok := c.RateLimiter.(*HeaderRateLimiter); ok {
				var res *reservation
				if res, werr = hl.reserve(ctx, areq); werr == nil {
					settle = res.settle
				}
			} else {
				werr = c.RateLimiter.Wait(ctx, areq)
			}

			if werr != nil {
				if breakerDone != nil {
					// Nothing was sent, so this says nothing about the server; it releases a half-open probe slot.
					breakerDone(nil, fmt.Errorf("%w: %w", ErrRequestNotSent, werr))
					breakerDone = nil
				}

				if resp, live, ok := offline(areq, werr); ok {
					refused(areq, resp, nil)
					return resp, live, nil
				}

				closeBody(areq)
				refused(areq, nil, werr)

				return nil, nil, stop(werr)
			}
		}

		if c.RequestLogHook != nil {
			c.RequestLogHook(logger, areq, attempt)
		}

		var started time.Time
		if c.AttemptHook != nil {
			started = time.Now()
		}

		var sendReq *http.Request

		sendReq, live = c.startAttempt(areq)

		resp, err = c.sendAttempt(httpClient, sendReq, req.bare)
		if resp != nil && err != nil {
			// http.Client returns a response with an error only when CheckRedirect refused a redirect, which it would
			// refuse again (see isPermanentError).
			err = &redirectRefusedError{err: err}
		}

		rep.ended()

		timedOut := !live.headersArrived()
		if timedOut {
			// AttemptTimeout fired (possibly just after headers arrived, in which case the body is already unreadable).
			// A response served from the cache has an in-memory body that doesn't depend on the attempt's context, so
			// keep it (e.g. a stale-if-error answer to this very timeout).
			if resp != nil && !rep.fromCache() {
				drainBody(resp.Body)
				resp = nil
			}

			if resp == nil && errors.Is(context.Cause(sendReq.Context()), ErrAttemptTimeout) {
				err = c.attemptTimeoutError(err)
			}
		}

		if breakerDone != nil {
			bresp, berr, masked := rep.breakerOutcome(resp, err)
			if masked && berr != nil && timedOut && errors.Is(context.Cause(sendReq.Context()), ErrAttemptTimeout) {
				berr = c.attemptTimeoutError(berr)
			}

			breakerDone(bresp, berr)
			breakerDone = nil
		}
		// Quota headers describe the host that answered, which differs from the requested one after a redirect.
		answered := req.Request

		if resp != nil {
			lastStatus = resp.StatusCode
			if resp.Request != nil {
				answered = resp.Request
			}
		}

		switch {
		case settle != nil:
			settle(answered, resp, rep.reachedNetwork(err))
			settle = nil
		case resp != nil && c.RateLimiter != nil && !cacheOnly:
			c.RateLimiter.Update(answered, resp)
		}

		// For AttemptHook: the attempt was sent unless it failed before it was, or the cache answered it without the
		// network (as with only-if-cached's 504, or a stale-while-revalidate answer, even one that started the refresh).
		// An attempt that failed before any connection was made for it reached no server either, so a request whose
		// method isn't idempotent may be retried. The breaker was still told of the failure: the host may be down.
		notSent := errors.Is(err, ErrRequestNotSent) || resp == nil && err != nil && rep.neverConnected()
		sent := !notSent && !rep.answeredFromStore()

		var shouldRetry bool
		// An answer to only-if-cached (a stored entry, or the cache's 504) reached no server, and a retry would get the
		// same answer: a stored 503 with max-age is returned at once, not replayed on every attempt.
		final := rep.gatewayTimedOut() || cacheOnly && rep.fromCache()

		shouldRetry, err = judge(resp, err, !notSent, final)
		if resp != nil && c.ResponseLogHook != nil {
			c.ResponseLogHook(logger, resp)
		}
		// attempted tells AttemptHook about this attempt, once what follows it is known.
		status := lastStatus
		if resp == nil {
			status = 0
		}

		attempted := func(err error, retrying bool, wait time.Duration) {
			if c.AttemptHook != nil {
				c.AttemptHook(ctx, AttemptInfo{
					Request: areq, Attempt: attempt, StatusCode: status, Err: err, Duration: time.Since(started),
					FromCache: rep.fromCache(), Sent: sent, Retrying: retrying, Wait: wait,
				})
			}
		}
		if !shouldRetry && err == nil && resp != nil && req.handler != nil {
			if resp, err = c.limitBody(resp); err != nil {
				attempted(err, false, 0)
				return nil, live, err
			}

			if herr := req.handler(resp); herr != nil {
				// The server answered, so this was sent, even if herr wraps another request's ErrRequestNotSent.
				shouldRetry, err = judge(resp, herr, true, final)
			}
		}

		if resp != nil && (shouldRetry || err != nil) {
			// A rejected response is not stored as its body is disposed of, so no later attempt or call gets it.
			rep.abandonStores()
		}

		if !shouldRetry || attempt >= c.RetryMax {
			attempted(err, false, 0)
		}

		if !shouldRetry {
			if err != nil && resp != nil {
				discardBody(resp, live)
				resp = nil
			}

			if attempt > 0 && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				// The context ended a retry sequence mid-attempt. Returning live lets the deferred release cancel it.
				return nil, live, &RetryError{Method: req.Method, URL: redacted, Attempts: attempt + 1, StatusCode: lastStatus, Err: err}
			}

			if attempt == 0 {
				err = describe(err)
			}

			return resp, live, err
		}

		if attempt >= c.RetryMax {
			break
		}

		if ra, ok := retryAfter(resp); ok {
			if limit := c.retryAfterMax(); limit > 0 && ra > limit {
				err = fmt.Errorf("%w: server asked to wait %v, limit is %v", ErrRetryAfterTooLong, ra, limit)
				attempted(err, false, 0)

				break
			}
		}

		wait := backoff(c.RetryWaitMin, c.RetryWaitMax, attempt, resp)
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Add(wait).Before(deadline) {
			// No retry could start before the deadline: give up now with what this attempt got, rather than sleep
			// until the deadline and return the bare context error.
			cause := fmt.Errorf("%w: the next retry, in %v, would start after the deadline", context.DeadlineExceeded, wait)
			if err != nil {
				cause = fmt.Errorf("%w (last error: %v)", cause, err)
			}

			err = cause
			attempted(err, false, 0)

			break
		}

		if c.RetryBudget != nil && !c.RetryBudget.TryRetry() {
			if err != nil {
				err = fmt.Errorf("%w (last error: %v)", ErrRetryBudgetExhausted, err)
			} else {
				err = ErrRetryBudgetExhausted
			}

			attempted(err, false, 0)

			break
		}

		attempted(err, true, wait)

		if resp != nil {
			// The cache may have served this response, or stored it and would answer a revalidation with it again: a
			// rejected 2xx is removed. Any rejected response, from the cache (a stored 503 with max-age, say) or the
			// network, also makes the later attempts revalidate, as with request no-cache, so that none is answered
			// by a fresh entry, which could be that very response, without asking the origin.
			reload = reload || resp.StatusCode >= 200 && resp.StatusCode < 300
			revalidate = true

			discardBody(resp, live)
		}

		live.release()
		live = nil

		logger.DebugContext(ctx, "retrying request", "method", req.Method, "url", redacted, "wait", wait, "remaining", c.RetryMax-attempt)

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()

			cause := ctx.Err()
			if err != nil {
				cause = fmt.Errorf("%w (last error: %v)", cause, err)
			}

			return nil, nil, &RetryError{Method: req.Method, URL: redacted, Attempts: attempt + 1, StatusCode: lastStatus, Err: cause}
		case <-timer.C:
		}
	}

	if c.ErrorHandler != nil {
		resp, err = c.ErrorHandler(resp, err, attempt+1)
		return resp, live, err
	}

	if req.lastResponse && resp != nil {
		// err, if any, says why the retries stopped or names the status; the response says more (see
		// Client.RoundTripperLastResponse).
		return resp, live, nil
	}

	rerr := &RetryError{Method: req.Method, URL: redacted, Attempts: attempt + 1, Err: err}
	if resp != nil {
		rerr.StatusCode = resp.StatusCode
		rerr.RetryAfter, _ = retryAfter(resp)
		rerr.Header = resp.Header
		rerr.Body = c.readErrorBody(resp, live)
		discardBody(resp, live)
	}

	return nil, live, rerr // the deferred release cancels the last attempt.
}

// readErrorBody reads the first bytes of resp's body for a RetryError: at most maxErrorBody, or MaxResponseBodySize if
// that is smaller, keeping what arrived if the read is cut short. The read ends at the earliest of the call's context,
// what is left of the attempt's AttemptTimeout, and, without an AttemptTimeout, errorBodyReadTimeout: when one passes,
// it cancels the attempt (live), which ends the read. Its caller disposes of the body (see discardBody).
func (c *Client) readErrorBody(resp *http.Response, live *attemptTimer) []byte {
	if resp.Body == nil || resp.Body == http.NoBody {
		return []byte{}
	}

	limit := int64(maxErrorBody)
	if c.MaxResponseBodySize > 0 && c.MaxResponseBodySize < limit {
		limit = c.MaxResponseBodySize
	}

	defer live.bodyDeadline()()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, limit))

	return body
}

// urlErrorURL is the URL of a *[url.Error] for u, as [http.Client] sets it: the password, if any, is replaced by "***".
func urlErrorURL(u *url.URL) string {
	if _, ok := u.User.Password(); ok {
		return strings.Replace(u.String(), u.User.String()+"@", u.User.Username()+":***@", 1)
	}

	return u.String()
}

// urlErrorOp is the Op of a *[url.Error] for method, as [http.Client] sets it ("Get" for GET).
func urlErrorOp(method string) string {
	if method == "" {
		return "Get"
	}

	return method[:1] + strings.ToLower(method[1:])
}

func (c *Client) attemptTimeoutError(err error) error {
	terr := &attemptTimeoutError{after: c.AttemptTimeout}
	if errors.Is(err, ErrRequestNotSent) {
		terr.err = err
	}

	return terr
}

// attemptTimeoutError is the error of an attempt that exceeded Client.AttemptTimeout. Like net/http's timeouts, it is a
// [net.Error] whose Timeout reports true, and it matches [context.DeadlineExceeded] as well as ErrAttemptTimeout.
type attemptTimeoutError struct {
	after time.Duration
	// the attempt's error, kept when it wraps ErrRequestNotSent; else nil.
	err error
}

func (e *attemptTimeoutError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("%v after %v: %v", ErrAttemptTimeout, e.after, e.err)
	}

	return fmt.Sprintf("%v after %v", ErrAttemptTimeout, e.after)
}

func (e *attemptTimeoutError) Unwrap() []error {
	if e.err != nil {
		return []error{ErrAttemptTimeout, context.DeadlineExceeded, e.err}
	}

	return []error{ErrAttemptTimeout, context.DeadlineExceeded}
}

func (e *attemptTimeoutError) Timeout() bool   { return true }
func (e *attemptTimeoutError) Temporary() bool { return true }

// attemptTimer holds an attempt's own context: cancelled by AttemptTimeout's timer, if any, and by release, which
// lets discardBody retire the attempt's connection.
type attemptTimer struct {
	cancel context.CancelCauseFunc
	// nil without AttemptTimeout.
	timer *time.Timer
	// when AttemptTimeout ends the attempt; zero without AttemptTimeout.
	deadline time.Time
}

func (c *Client) startAttempt(req *http.Request) (*http.Request, *attemptTimer) {
	ctx := req.Context()

	var deadline time.Time
	if c.AttemptTimeout > 0 {
		// The cache bounds its backend's Gets by the attempt's deadline, which the timer enforces, so it needs to know
		// it.
		deadline = time.Now().Add(c.AttemptTimeout)
		ctx = withAttemptDeadline(ctx, deadline)
	}

	ctx, cancel := context.WithCancelCause(ctx)

	t := &attemptTimer{cancel: cancel, deadline: deadline}
	if c.AttemptTimeout > 0 {
		t.timer = time.AfterFunc(c.AttemptTimeout, func() { cancel(ErrAttemptTimeout) })
	}

	return req.WithContext(ctx), t
}

func (t *attemptTimer) headersArrived() bool {
	if t == nil || t.timer == nil || t.timer.Stop() {
		return true
	}

	t.cancel(ErrAttemptTimeout) // no-op if the timer's cancel already ran.

	return false
}

// bodyDeadline bounds reading the attempt's response body, which AttemptTimeout's timer no longer does once the
// headers have arrived: until the stop function it returns is called, it cancels the attempt, ending the read, when what
// is left of AttemptTimeout passes or, without an AttemptTimeout, after errorBodyReadTimeout. Without t it does nothing.
func (t *attemptTimer) bodyDeadline() (stop func() bool) {
	if t == nil {
		return func() bool { return false }
	}

	cause, left := error(nil), errorBodyReadTimeout
	if !t.deadline.IsZero() {
		cause, left = ErrAttemptTimeout, time.Until(t.deadline)
	}

	return time.AfterFunc(left, func() { t.cancel(cause) }).Stop
}

func (t *attemptTimer) release() {
	if t != nil {
		if t.timer != nil {
			t.timer.Stop()
		}

		t.cancel(nil)
	}
}

type releaseOnCloseBody struct {
	io.ReadCloser
	release func()
	once    sync.Once
}

func (b *releaseOnCloseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		b.once.Do(b.release)
	}

	return n, err
}

func (b *releaseOnCloseBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)

	return err
}

// Get issues a GET to url. It is GetWithContext with [context.Background].
func (c *Client) Get(url string) (*http.Response, error) {
	return c.GetWithContext(context.Background(), url)
}

// GetWithContext issues a GET to url. ctx is the request's context: it ends the call, including any retry, when it is
// done, and middleware, hooks and the transport see it on every attempt.
func (c *Client) GetWithContext(ctx context.Context, url string) (*http.Response, error) {
	return c.send(ctx, http.MethodGet, url, "", nil)
}

// Head issues a HEAD to url. It is HeadWithContext with [context.Background].
func (c *Client) Head(url string) (*http.Response, error) {
	return c.HeadWithContext(context.Background(), url)
}

// HeadWithContext issues a HEAD to url, with ctx as the request's context (see GetWithContext).
func (c *Client) HeadWithContext(ctx context.Context, url string) (*http.Response, error) {
	return c.send(ctx, http.MethodHead, url, "", nil)
}

// Post issues a POST to url with the given Content-Type, with the signature of [http.Client.Post], closing body if it is
// an [io.Closer] (a change from earlier versions; see PostWithContext). It is PostWithContext with [context.Background].
func (c *Client) Post(url, bodyType string, body io.Reader) (*http.Response, error) {
	return c.PostWithContext(context.Background(), url, bodyType, body)
}

// PostWithContext issues a POST to url with the given Content-Type, with ctx as the request's context (see
// GetWithContext). body may be nil; it is replayed on retries as NewRequest describes for an [io.Reader]. As with
// [http.Client.Post], if body is an [io.Closer], it is closed once the call is done, even on an error. Earlier versions of
// this package left it open: a caller that goes on using body afterwards, such as an *[os.File] it seeks back to send
// again, must now hide its Close method, passing struct{ [io.Reader] }{f}. For a body of another type NewRequest accepts,
// such as []byte or a func returning a fresh reader for each attempt, use NewRequestWithContext and DoRequest.
func (c *Client) PostWithContext(ctx context.Context, url, bodyType string, body io.Reader) (*http.Response, error) {
	if closer, ok := body.(io.Closer); ok {
		defer func() { _ = closer.Close() }()
	}

	return c.send(ctx, http.MethodPost, url, bodyType, body)
}

// PostForm issues a POST to url with data URL-encoded as the body. It is PostFormWithContext with [context.Background].
func (c *Client) PostForm(url string, data url.Values) (*http.Response, error) {
	return c.PostFormWithContext(context.Background(), url, data)
}

// PostFormWithContext issues a POST to url with data URL-encoded as the body, with ctx as the request's context (see
// GetWithContext).
func (c *Client) PostFormWithContext(ctx context.Context, url string, data url.Values) (*http.Response, error) {
	return c.send(ctx, http.MethodPost, url, "application/x-www-form-urlencoded", data.Encode())
}

// Put issues a PUT to url with the given Content-Type, closing body if it is an [io.Closer] (a change from earlier
// versions; see PostWithContext). It is PutWithContext with [context.Background].
func (c *Client) Put(url, bodyType string, body io.Reader) (*http.Response, error) {
	return c.PutWithContext(context.Background(), url, bodyType, body)
}

// PutWithContext issues a PUT to url with the given Content-Type, with ctx as the request's context (see
// GetWithContext). body may be nil; it is replayed on retries as NewRequest describes for an [io.Reader]. As with
// PostWithContext, if body is an [io.Closer], it is closed once the call is done, even on an error, which earlier
// versions of this package didn't do: see PostWithContext for keeping a body such as an *[os.File] open. For a body of
// another type NewRequest accepts, use NewRequestWithContext and DoRequest.
func (c *Client) PutWithContext(ctx context.Context, url, bodyType string, body io.Reader) (*http.Response, error) {
	if closer, ok := body.(io.Closer); ok {
		defer func() { _ = closer.Close() }()
	}

	return c.send(ctx, http.MethodPut, url, bodyType, body)
}

// Patch issues a PATCH to url with the given Content-Type, closing body if it is an [io.Closer] (a change from earlier
// versions; see PostWithContext). It is PatchWithContext with [context.Background].
func (c *Client) Patch(url, bodyType string, body io.Reader) (*http.Response, error) {
	return c.PatchWithContext(context.Background(), url, bodyType, body)
}

// PatchWithContext issues a PATCH to url with the given Content-Type, with ctx as the request's context (see
// GetWithContext). body may be nil; it is replayed on retries as NewRequest describes for an [io.Reader]. As with
// PostWithContext, if body is an [io.Closer], it is closed once the call is done, even on an error, which earlier
// versions of this package didn't do: see PostWithContext for keeping a body such as an *[os.File] open. For a body of
// another type NewRequest accepts, use NewRequestWithContext and DoRequest.
func (c *Client) PatchWithContext(ctx context.Context, url, bodyType string, body io.Reader) (*http.Response, error) {
	if closer, ok := body.(io.Closer); ok {
		defer func() { _ = closer.Close() }()
	}

	return c.send(ctx, http.MethodPatch, url, bodyType, body)
}

// Delete issues a DELETE to url. It is DeleteWithContext with [context.Background].
func (c *Client) Delete(url string) (*http.Response, error) {
	return c.DeleteWithContext(context.Background(), url)
}

// DeleteWithContext issues a DELETE to url, with ctx as the request's context (see GetWithContext).
func (c *Client) DeleteWithContext(ctx context.Context, url string) (*http.Response, error) {
	return c.send(ctx, http.MethodDelete, url, "", nil)
}

func (c *Client) send(ctx context.Context, method, url, contentType string, body any) (*http.Response, error) {
	req, err := NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}

	if contentType != "" {
		req.Header.Set(HeaderContentType, contentType)
	}

	return c.DoRequest(req)
}

func isIdempotent(req *http.Request) bool {
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	}

	return req.Header.Get(HeaderIdempotencyKey) != "" || req.Header.Get(HeaderXIdempotencyKey) != ""
}

func (c *Client) retryAfterMax() time.Duration {
	if c.RetryAfterMax == 0 {
		return DefaultRetryAfterMax
	}

	return c.RetryAfterMax
}

func (c *Client) retrySafe(req *http.Request) bool {
	if isIdempotent(req) {
		return true
	}

	return c.IdempotencyKeys != nil && req.Header.Get(c.IdempotencyKeys.header()) != ""
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		req.Body.Close()
	}
}

// discardBody disposes of the body of a response, which live sent, that the caller never sees. A 5xx's connection is
// retired: behind a load balancer, a kept-alive connection would lead the retries, and later calls, back to the same
// failing server. Closing the body unread isn't enough, as net/http's HTTP/1 transport then drains a short body itself
// and reuses the connection; cancelling the attempt's context first makes it close the connection instead. Any other
// body is drained, so that its connection can be reused. On HTTP/2 the cancellation only resets the response's stream:
// the connection, which other requests share, stays in use. The drain is bounded as readErrorBody's read is (see
// attemptTimer.bodyDeadline): a body that stalls cancels the attempt, which retires its connection.
func discardBody(resp *http.Response, live *attemptTimer) {
	if resp.StatusCode < 500 {
		defer live.bodyDeadline()()

		drainBody(resp.Body)

		return
	}

	live.release()

	if b, ok := resp.Body.(*releaseOnCloseBody); ok {
		b.once.Do(b.release) // Do's own attempt context.
	}

	if resp.Body != nil {
		resp.Body.Close()
	}
}

// discardReturned disposes of resp, a response do returned, as discardBody does: a 5xx is closed, and any other is
// drained, bounded by errorBodyReadTimeout (see drainBodyBounded), since its attempt's timer is gone by then. Closing
// the body, from either, releases the call's contexts (see releaseOnCloseBody), which ends a read from the network; a
// body an ErrorHandler made is closed too, which ends a read from it if it allows Close during Read.
func discardReturned(resp *http.Response) {
	if resp.StatusCode >= 500 {
		if b, ok := resp.Body.(*releaseOnCloseBody); ok {
			b.once.Do(b.release) // before the close, so the connection is dropped, not drained and reused.
		}

		if resp.Body != nil {
			resp.Body.Close()
		}

		return
	}

	drainBodyBounded(context.Background(), resp.Body)
}

// drainBodyBounded drains body, from a response to a request with ctx, as drainBody does, but bounded as
// attemptTimer.bodyDeadline bounds a read without an AttemptTimeout: once errorBodyReadTimeout passes, or what is left
// of ctx's deadline or its attempt's (see requestDeadline) if that is sooner, body is closed, which ends the read. The
// body must allow Close during Read, as net/http's do; it is closed once, whichever ends the drain.
func drainBodyBounded(ctx context.Context, body io.ReadCloser) {
	if body == nil {
		return
	}

	var once sync.Once

	closeBody := func() { once.Do(func() { body.Close() }) }

	left := errorBodyReadTimeout
	if deadline, ok := requestDeadline(ctx); ok {
		left = min(left, time.Until(deadline))
	}

	timer := time.AfterFunc(left, closeBody)
	_, _ = io.Copy(io.Discard, io.LimitReader(body, respReadLimit))

	timer.Stop()
	closeBody()
}

func drainBody(body io.ReadCloser) {
	if body == nil {
		return
	}
	defer body.Close()

	_, _ = io.Copy(io.Discard, io.LimitReader(body, respReadLimit))
}

var (
	_ HTTPClient = (*http.Client)(nil)
	_ HTTPClient = (*Client)(nil)
)
