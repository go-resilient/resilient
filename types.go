package resilient

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sync/atomic"
	"time"
)

// HTTPClient is the set of methods *[http.Client] and *Client share, which is every method of *[http.Client], so code
// that only needs them can accept either.
type HTTPClient interface {
	// Do sends req and returns its response, closing req's body.
	Do(req *http.Request) (*http.Response, error)
	// Get issues a GET to url.
	Get(url string) (*http.Response, error)

	// Head issues a HEAD to url.
	Head(url string) (*http.Response, error)

	// Post issues a POST to url with the given Content-Type, closing body if it is an io.Closer.
	Post(url, contentType string, body io.Reader) (*http.Response, error)

	// PostForm issues a POST to url with data URL-encoded as the body.
	PostForm(url string, data url.Values) (*http.Response, error)

	// CloseIdleConnections closes connections that aren't in use, if the transport supports that.
	CloseIdleConnections()
}

// TokenSource supplies bearer tokens. Implementations must be safe for concurrent use.
type TokenSource interface {
	// Token returns a token to send. rejected is "" normally, or a token the server just refused with 401, meaning a
	// fresh one is needed.
	Token(ctx context.Context, rejected string) (string, error)
}

type tokenFetch struct {
	done  chan struct{}
	token string
	err   error

	// panicked is set when fetch panicked: every caller waiting for it panics again with it.
	panicked *panicError
}

// Backoff returns how long to wait before the next attempt. attemptNum is 0 for the wait after the first attempt. resp
// may be nil.
type Backoff func(min, max time.Duration, attemptNum int, resp *http.Response) time.Duration

// CircuitBreaker decides whether a request may be sent. Implementations must be safe for concurrent use.
type CircuitBreaker interface {
	// Allow reports whether req may be sent. When it may, done must be called exactly once with the attempt's result.
	//
	// Through Client, req carries the caller's context (not the one Client.Timeout derives from it), and done is told
	// what happened with the server, which may differ from what the caller gets: an attempt the ETag cache answered
	// without the network (a fresh HIT, or a stale-while-revalidate STALE) is reported as a nil response and an error
	// wrapping ErrRequestNotSent, and a stale-if-error answer is reported as the 5xx response (its body already closed)
	// or the error it replaced. A result whose error wraps ErrRequestNotSent (also a token failure, a RateLimiter
	// refusal, or a timeout before sending) says nothing about the server and should not be counted. An entry the cache
	// revalidated is reported as the response built from it (the stored 200, say), except a stored 5xx (a 501 or a 503
	// with a validator), which is reported as the 304 the server sent: the server confirmed the entry, and didn't fail.
	// When Allow refuses, Client may answer from the ETag cache without the network (see WithETagCache), which done is
	// never told about, since Allow took no slot.
	//
	// An attempt whose caller's context ended gets that context's error, which a breaker can't tell from a server that
	// hangs: HostCircuitBreaker ignores it unless WithSlowCallThreshold is set, using the attempt's timing that Client
	// puts in req's context. The simplest way to have a hanging server counted is a Client.AttemptTimeout below
	// callers' deadlines, whose expiry is a failure.
	Allow(req *http.Request) (done func(resp *http.Response, err error), err error)
}

// CircuitBreakerOption configures a HostCircuitBreaker.
type CircuitBreakerOption func(*HostCircuitBreaker)

type circuit struct {
	state CircuitState
	// incremented on every transition; stale results are ignored.
	gen uint64

	failures int
	openedAt time.Time
	// half-open probes in flight.
	inFlight int

	// when a failure was last counted or the state last changed; for sweeping.
	changed time.Time
}

type stateChange struct {
	host     string
	from, to CircuitState
}

type attemptReportKey struct{}

// attemptNumberKey holds the number of the attempt a request belongs to (see AttemptFromContext).
type attemptNumberKey struct{}

// RetryBudget limits retries as a share of traffic, so retries can't multiply load on a struggling server.
// Implementations must be safe for concurrent use.
type RetryBudget interface {
	// Request records a request's first attempt. Do calls it once per call.
	Request()
	// TryRetry reports whether a retry may be sent, consuming budget if so.
	TryRetry() bool
}

type budgetBucket struct {
	// zero: unused
	start time.Time

	requests int64
	retries  int64
}

// Cache stores responses for the cache transport. Implementations must be safe for concurrent use and must persist
// every CachedResponse field; an entry whose StatusCode is 0 (such as a Vary marker or a URL generation record) is
// never served. The cache transport never mutates a *CachedResponse returned by Get and never uses one passed to Set
// after Set returns, so implementations may store and return pointers directly. Keys hold request URLs as sent,
// credentials in userinfo or the query included (see DefaultCacheKey), so implementations should store a hash of them,
// as EncodeCachedResponse does, rather than the keys themselves.
type Cache interface {
	Get(ctx context.Context, key string) (*CachedResponse, bool, error)
	Set(ctx context.Context, key string, resp *CachedResponse) error
	Delete(ctx context.Context, key string) error
}

// CacheClearer is a Cache that can remove every entry it holds, which Client.ClearCache needs. MemoryCache and
// DiskCache implement it, and RedisCache does when its RedisClient is a RedisScanner.
type CacheClearer interface {
	// Clear removes every entry. Entries stored while it runs may or may not be removed.
	Clear(ctx context.Context) error
}

// CacheRenewer is a Cache that can renew an entry's lifetime without rewriting it, as a RedisCache can. The cache
// transport renews a Vary marker, through Renew, whenever it stores a variant under it, and a URL's generation record
// whenever it stores an entry under it (see NewCacheTransport), so that each lives as long as its newest entry; writing
// one back instead could restore one an invalidation had just deleted. A Cache that wraps a RedisCache (to add
// metrics, say) should implement CacheRenewer by calling the RedisCache's Renew: otherwise markers and records are
// never renewed, and each expires, with every entry stored under it, its TTL after it was written, however hot its
// entries are. A generic wrapper, whose wrapped Cache may not be a CacheRenewer, must then return an error wrapping
// [errors.ErrUnsupported], not nil, from Renew: nil says that the entry was renewed, and counts as a backend call that
// finished in time. Like CacheClearer, it doesn't embed Cache: the cache transport looks for it on the Cache it was
// given.
type CacheRenewer interface {
	// Renew renews the lifetime of key's entry, if there is one, without rewriting it; it must not create one. It is
	// bounded and counted as Get, Set and Delete are (see WithCacheBackendTimeout). An error wrapping
	// errors.ErrUnsupported says that it can't renew anything, as for a RedisCache whose RedisClient isn't a
	// RedisExpirer or whose entries never expire: the call is then neither logged nor counted as a backend call.
	Renew(ctx context.Context, key string) error
}

// CacheAdder is a Cache that can store an entry only where there is none, atomically, as MemoryCache, DiskCache and
// RedisCache can (RedisCache when its RedisClient is a RedisAdder). The cache transport creates a URL's generation
// record with Add (see NewCacheTransport), so that it never replaces one another process has just created, which would
// make the entries that process stores under it misses. Without it, the transport uses Get and then Set: still sound,
// since generations are random and never reused, but two processes creating one record at once can each cost the
// other a refetch. Like CacheRenewer, it doesn't embed Cache: the cache transport looks for it on the Cache it was
// given, so a Cache that wraps another should forward Add to it, returning an error wrapping [errors.ErrUnsupported] if
// the wrapped Cache can't add.
type CacheAdder interface {
	// Add stores resp under key unless key holds an entry already, which it leaves as it is, and reports whether it
	// stored resp. It is bounded and counted as Get, Set and Delete are (see WithCacheBackendTimeout). An error wrapping
	// errors.ErrUnsupported says that it can't add anything: the cache transport then uses Set.
	Add(ctx context.Context, key string, resp *CachedResponse) (bool, error)
}

// CacheOption configures the transport returned by NewCacheTransport.
type CacheOption func(*cacheTransport)

type byteRange struct{ start, end int64 }

// ErrorHandler is called when retries are exhausted. Its return values are returned from Do. The response body is left
// open for it to handle.
type ErrorHandler func(resp *http.Response, err error, numTries int) (*http.Response, error)

// PrepareRetry is called before every retry (not the first attempt) with the request that retry will send: a copy of
// the Request made for that attempt, with its own Header map and body. Its changes apply to that attempt only, so it
// sees the Request's original headers each time, and the caller's Request is never modified. An error aborts the
// request.
type PrepareRetry func(req *http.Request) error

// ResponseHandlerFunc processes a response as part of its attempt (see Request.SetResponseHandler).
type ResponseHandlerFunc func(resp *http.Response) error

// RequestLogHook is called before every attempt with the request that attempt will send; attempt is 0 for the first.
type RequestLogHook func(logger *slog.Logger, req *http.Request, attempt int)

// ResponseLogHook is called after every attempt that produced a response. It must not close the body.
type ResponseLogHook func(logger *slog.Logger, resp *http.Response)

// AttemptHook is called after every attempt Do makes, including the last, with what happened to it (see
// AttemptInfo). ctx is the call's context. It is called on the goroutine running Do, before Do waits for the next
// attempt, so it should return quickly. It must not close or read the attempt's response body, which it doesn't see.
type AttemptHook func(ctx context.Context, info AttemptInfo)

// AttemptInfo describes an attempt for AttemptHook.
type AttemptInfo struct {
	// Request is the request the attempt sent, or was to send: a copy of the caller's, made for that attempt.
	Request *http.Request

	// Attempt is the attempt's number, 0 for the first, as RequestLogHook and Backoff number them.
	Attempt int

	// StatusCode is the status of the attempt's response, or 0 if it got none.
	StatusCode int

	// Err is the attempt's error: the transport's, a response handler's or CheckRetry's, or the refusal of
	// Client.CircuitBreaker or Client.RateLimiter (Err wraps ErrCircuitOpen, say) for an attempt that was never sent. It
	// is nil for an attempt that got a response CheckRetry accepted.
	Err error

	// Duration is how long the attempt took, from handing it to Middleware until its response headers arrived and its
	// response handler, if any, returned. It is 0 for an attempt that was refused before it was sent.
	Duration time.Duration

	// FromCache reports whether the ETag cache built the response (a fresh or stale entry, a 304 revalidation, or the
	// 504 Gateway Timeout it builds for a request with Cache-Control: only-if-cached that it has nothing to serve),
	// whatever its X-Cache header says.
	FromCache bool

	// Sent reports whether the attempt's request was handed to the transport and went on to the network. It is false
	// for an attempt that was never sent: refused by Client.CircuitBreaker or Client.RateLimiter (even when the ETag
	// cache answered it then), stopped by PrepareRetry, or failed with an error wrapping ErrRequestNotSent (such as a
	// context that had ended before the attempt, or a BearerAuth token error) or failed before net/http's transport got
	// a connection for it (such as a refused dial or a DNS failure); and for one the ETag cache answered
	// without the network, from a fresh entry, a stale-while-revalidate one (even one that started the background
	// refresh, which is a request of its own) or with only-if-cached's 504. A 304 revalidation, a stale-if-error answer
	// to a failed request, or an answer shared with an identical request in flight (WithCoalescing) counts as sent. So
	// does an answer a Middleware built itself without calling the transport beneath it: Do can't tell it from the
	// server's.
	Sent bool

	// Retrying reports whether Do will make another attempt, after waiting Wait. The call's context may still end
	// during the wait, in which case no further attempt follows.
	Retrying bool

	// Wait is the backoff before the next attempt, or 0 when Retrying is false.
	Wait time.Duration
}

// Option configures a Client in New.
type Option func(*Client)

type etagConfig struct {
	cache Cache
	opts  []CacheOption
}

type proxyConfig struct {
	proxy func(*http.Request) (*url.URL, error)
	// from WithProxyURL.
	err error
}

// SSRFOption configures the guard installed by WithSSRFGuard.
type SSRFOption func(*ssrfGuard)

// SSRFResolver resolves host names for WithSSRFResolver. *[net.Resolver] implements it.
type SSRFResolver interface {
	// LookupNetIP returns host's addresses. network is "ip", "ip4" or "ip6".
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type ssrfConfig struct {
	opts []SSRFOption
	// the guard this one is added to; nil for none (see WithSSRFKeepGuard).
	prev *ssrfConfig
}

type dialFunc = func(ctx context.Context, network, address string) (net.Conn, error)

type tlsConfig struct{ config *tls.Config }

type ssrfGuard struct {
	allow, deny []netip.Prefix
	// an invalid prefix was denied.
	denyAll bool
	// set by WithSSRFNoProxy.
	noProxy bool
	// set by WithSSRFTransportDial.
	transportDial bool
	// set by WithSSRFKeepGuard.
	keep bool

	dialer net.Dialer
	// dialer was set by WithSSRFDialer.
	dialerSet bool
	// set by WithSSRFResolver.
	resolver SSRFResolver

	// the guard of the transport this one was put on, which must let every address through too; nil for none.
	inner *ssrfGuard

	// the transport's; nil for none.
	proxy func(*http.Request) (*url.URL, error)
}

type ssrfTransport struct {
	guard *ssrfGuard
	// what NewSSRFTransport was given; never sent through.
	base *http.Transport

	// dials through the guard, never uses a proxy.
	direct *http.Transport

	// always uses the proxy; nil without guard.proxy.
	proxied *http.Transport
}

type ssrfProxyKey struct{}

type sharedCall struct {
	key string
	// the shared request's.
	ctx context.Context

	cancel context.CancelFunc
	// the clone run sends.
	req *http.Request

	// closed once resp or err is set.
	headers chan struct{}

	// callers still taking part.
	parts map[*participant]struct{}

	// shared bodies closed unread that the pump is draining (see sharedBody.Close).
	draining int

	// as next returned it; only the pump or a stream's owner reads it after headers.
	resp *http.Response

	// resp when it arrived, without Body: what callers copy.
	head http.Response

	// non-nil when the body is shared.
	pump *pump

	// a stream body was handed to a caller, or closed.
	owned bool

	// perCaller marks a response only the leader may have (see identityChanged).
	perCaller bool

	// stored is set by the first caller whose cache transport stores the shared response (see sharedBody.claimStore).
	stored atomic.Bool

	err error
}

type codecMeta struct {
	// hashCacheKey(key): the key itself may hold URLs with tokens.
	KeyHash string `json:"keyHash"`

	ETag         string      `json:"etag,omitempty"`
	LastModified string      `json:"lastModified,omitempty"`
	StatusCode   int         `json:"statusCode"`
	Header       http.Header `json:"header,omitempty"`
	StoredAt     time.Time   `json:"storedAt"`
	RequestTime  time.Time   `json:"requestTime"`
	Uncompressed bool        `json:"uncompressed,omitempty"`
	VaryFields   []string    `json:"varyFields,omitempty"`
	Generation   string      `json:"generation,omitempty"`
	// optional, so that entries of earlier releases decode with none and no format version bump is needed.
	URLGeneration string `json:"urlGeneration,omitempty"`

	MarkedStale bool `json:"markedStale,omitempty"`
}

type diskItem struct {
	name string
	size int64
}

type freshness struct {
	age, lifetime time.Duration
	// age - lifetime; > 0 once stale.
	staleness time.Duration

	// usable without validation.
	fresh bool

	// stale serving forbidden.
	mustRevalidate bool

	// the request's max-stale accepts the entry stale.
	maxStale bool

	// the entry's status code.
	status int

	// stale-if-error / stale-while-revalidate.
	sie, swr time.Duration

	hasSIE, hasSWR bool
}

// heuristic is how the cache assigns a freshness lifetime to a response without an explicit one (see
// WithHeuristicFreshness); the zero value assigns none.
type heuristic struct {
	fraction float64
	max      time.Duration
}

type memEntry struct {
	key  string
	resp *CachedResponse
	size int64
}

// MemoryCacheOption configures a MemoryCache.
type MemoryCacheOption func(*MemoryCache)

// Middleware wraps the sending of each attempt. It has the usual transport middleware shape, so existing RoundTripper
// wrappers can be used directly. A Client builds its chain once, when it first needs it, and every request, attempt and
// goroutine shares it, including requests sent through StandardClient. With WithETagCache it builds a second chain, the
// first time the circuit breaker or the rate limiter refuses a request, which ends in the cache's offline lookup
// rather than the network (see WithETagCache). So a constructor may run more than once per Client: once for each
// chain (and again when Client.Middleware is set to a different slice), the second time at the first refused request.
// It must not have once-only side effects, such as registering a metric, and state it creates, such as a rate limiter,
// token cache or quota, is the chain's: share state between chains by creating it outside the constructor. The
// RoundTripper it returns runs once per attempt and must be safe for concurrent use. Redirects followed by Do run beneath the chain, so middleware sees only the first request of each
// attempt. Through StandardClient each redirect hop is its own request: hops that may carry credentials (see
// Client.SensitiveHeaders) run the chain, but once a hop may not, it and every later hop skip the chain, so credentials
// added by middleware don't follow. Middleware must follow the [http.RoundTripper]
// contract: clone a request before changing it, and close bodies it doesn't return.
type Middleware func(next http.RoundTripper) http.RoundTripper

type attemptClientKey struct{}

// CheckRetry decides whether a request should be retried after an attempt. A non-nil error takes the place of the
// attempt's error, except that after the first attempt an error the attempt's error already wraps (such as the context's
// error, which DefaultRetryPolicy returns) leaves the attempt's error, which names the request, in place. When
// CheckRetry returns false, Do returns immediately.
type CheckRetry func(ctx context.Context, resp *http.Response, err error) (bool, error)

// RateLimiter paces requests. Implementations must be safe for concurrent use.
type RateLimiter interface {
	// Wait blocks until req may be sent, or returns why it may not.
	Wait(ctx context.Context, req *http.Request) error
	// Update learns from a response to req.
	Update(req *http.Request, resp *http.Response)
}

// RateLimiterOption configures a HeaderRateLimiter.
type RateLimiterOption func(*HeaderRateLimiter)

type windowMark struct {
	id, cuts uint64
}

// RedisClient is the subset of a Redis client RedisCache needs. Adapt your client in a few lines; for example, with
// go-redis v9:
//
//	type goRedis struct{ c *redis.Client }
//
//	func (r goRedis) Get(ctx context.Context, key string) ([]byte, error) {
//		b, err := r.c.Get(ctx, key).Bytes()
//		if errors.Is(err, redis.Nil) {
//			return nil, nil
//		}
//		return b, err
//	}
//	func (r goRedis) Set(ctx context.Context, key string, v []byte, ttl time.Duration) error {
//		return r.c.Set(ctx, key, v, ttl).Err()
//	}
//	func (r goRedis) Del(ctx context.Context, key string) error { return r.c.Del(ctx, key).Err() }
type RedisClient interface {
	// Get returns (nil, nil) when key does not exist.
	Get(ctx context.Context, key string) ([]byte, error)
	// Set stores value; ttl 0 means no expiry.
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Del(ctx context.Context, key string) error
}

// RedisScanner is a RedisClient that can also list keys, which RedisCache.Clear needs. With go-redis v9, for example:
//
//	func (r goRedis) Scan(ctx context.Context, match string) ([]string, error) {
//		var keys []string
//		iter := r.c.Scan(ctx, 0, match, 1000).Iterator()
//		for iter.Next(ctx) {
//			keys = append(keys, iter.Val())
//		}
//		return keys, iter.Err()
//	}
type RedisScanner interface {
	RedisClient
	// Scan returns the keys matching the glob-style pattern match, as Redis's SCAN with MATCH does. A key may be
	// returned more than once.
	Scan(ctx context.Context, match string) ([]string, error)
}

// RedisExpirer is a RedisClient that can also renew a key's time to live without rewriting its value. When its
// RedisClient implements it, RedisCache renews a Vary marker's TTL each time a variant is stored under the marker, and
// a URL generation record's each time an entry is stored under it (see WithRedisTTL). With go-redis v9, for example:
//
//	func (r goRedis) Expire(ctx context.Context, key string, ttl time.Duration) error {
//		return r.c.Expire(ctx, key, ttl).Err()
//	}
type RedisExpirer interface {
	RedisClient
	// Expire sets key's time to live to ttl (> 0), as Redis's EXPIRE does; it must do nothing when key doesn't exist.
	Expire(ctx context.Context, key string, ttl time.Duration) error
}

// RedisAdder is a RedisClient that can also set a key only if it doesn't exist, which RedisCache.Add needs (see
// CacheAdder). With go-redis v9, for example:
//
//	func (r goRedis) SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
//		return r.c.SetNX(ctx, key, value, ttl).Result()
//	}
type RedisAdder interface {
	RedisClient
	// SetNX sets key to value, with ttl as its time to live (0 means none), only if key doesn't exist, as Redis's SET
	// with NX (and PX) does, and reports whether it did.
	SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error)
}

// RedisCacheOption configures a RedisCache.
type RedisCacheOption func(*RedisCache)
