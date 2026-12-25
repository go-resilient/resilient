package resilient

import (
	"hash/crc32"
	"log/slog"
	"net/netip"
	"regexp"
	"sync"
	"time"
)

const tokenExpiryLeeway = 10 * time.Second

// net/http's bounds on draining a response body closed early, which a coalesced shared body follows (see
// coalescer.drain).
const (
	maxPostCloseReadBytes = 256 << 10
	maxPostCloseReadTime  = 50 * time.Millisecond
)

const (
	// CircuitClosed lets requests through.
	CircuitClosed CircuitState = iota
	// CircuitOpen refuses requests until the open period ends.
	CircuitOpen
	// CircuitHalfOpen lets a limited number of trial requests through to probe the host.
	CircuitHalfOpen
)

const budgetBuckets = 10

const defaultMaxBodySize = 10 << 20

var uncacheableHeaders = []string{
	HeaderSetCookie, HeaderConnection, HeaderKeepAlive, HeaderProxyAuthenticate, HeaderProxyAuthorization,
	HeaderProxyConnection, HeaderTE, HeaderTrailer, HeaderTransferEncoding, HeaderUpgrade,
}

var unkeyedHeaders = map[string]bool{
	HeaderIfNoneMatch: true, HeaderIfModifiedSince: true, HeaderIfMatch: true, HeaderIfUnmodifiedSince: true,
	HeaderIfRange: true, HeaderRange: true, HeaderCacheControl: true, HeaderPragma: true,
	HeaderTraceparent: true, HeaderTracestate: true, HeaderBaggage: true, HeaderSentryTrace: true, HeaderB3: true,
	HeaderXAmznTraceID: true, HeaderXCloudTraceContext: true, HeaderUberTraceID: true,
	HeaderJaegerDebugID: true, HeaderXOTSpanContext: true, HeaderGRPCTraceBin: true,
	HeaderNewrelic: true, HeaderElasticAPMTraceparent: true, HeaderXDynatrace: true, HeaderSingularityheader: true,
	HeaderXHoneycombTrace: true, HeaderXTraceID: true, HeaderXSpanID: true,
	HeaderXRequestID: true, HeaderRequestID: true, HeaderXCorrelationID: true, HeaderIdempotencyKey: true,
}

var unkeyedPrefixes = []string{headerPrefixXB3, headerPrefixXDatadog, headerPrefixXInstana, headerPrefixOTTracer, headerPrefixOTBaggage, headerPrefixUberctx}

const backgroundRevalidateTimeout = 30 * time.Second

// emptyDirectiveValue is what parseCacheControl records for a directive given an empty argument ("max-stale=", or
// max-stale=""), which no directive accepts, so that it is told apart from one given none ("max-stale").
const emptyDirectiveValue = "="

// The heuristic freshness WithHeuristicFreshness defaults to: the share of the time since Last-Modified (RFC 9111
// §4.2.2's typical 10%), and the most it gives.
const (
	defaultHeuristicFraction = 0.1
	defaultHeuristicMax      = 24 * time.Hour
)

const defaultCacheBackendTimeout = time.Second

// cacheBackendCoolOff is how long the cache transport skips its backend after cacheBackendCoolOffAfter consecutive
// calls to it ran past their budget.
const cacheBackendCoolOff = 5 * time.Second

// cacheBackendCoolOffAfter is how many consecutive backend calls must run past their budget (time out, or return late)
// to start a cool-off; a call that finishes within its budget resets the count.
const cacheBackendCoolOffAfter = 3

// maxBackgroundCacheDeletes is how many deletes made without having seen the entry (the lookup was skipped or failed)
// may run at once, off the request path; more are dropped.
const maxBackgroundCacheDeletes = 16

// generationBytes is how many random bytes make the Generation of a Vary marker or of a URL generation record.
const generationBytes = 16

// encodingGzip is the gzip content coding, the one Go's transport asks for, and decodes, on a GET without
// Accept-Encoding.
const encodingGzip = "gzip"

// urlStripes is how many stripes the cache transport hashes URLs into, each with an invalidation epoch (see
// cacheTransport.invalidateURL): an invalidation stops the stores of every URL in its stripe that are in flight, so
// with 4096, 100 invalidations lose about 2.4% of the stores in flight across them, for 48 KiB per transport.
const urlStripes = 4096

// urlGenerationKeyPrefix starts the key of a URL generation record (see urlGenerationKey).
const urlGenerationKeyPrefix = "url-generation "

// requestContentHeaders, with every Content-* header, describe a request's own content, not what it asks for: an unsafe
// request invalidates the GET keyed without them as well as the one keyed with them (see invalidate).
var requestContentHeaders = []string{
	HeaderDigest, HeaderExpect, HeaderReprDigest, HeaderTrailer, HeaderTransferEncoding,
}

var callerConditionals = []string{HeaderIfNoneMatch, HeaderIfModifiedSince, HeaderIfMatch, HeaderIfUnmodifiedSince, HeaderIfRange}

// The X-Cache values (see HeaderXCache) the cache transport sets on the responses it builds: CacheStatusHit on a fresh
// (heuristically fresh included) or revalidated entry, and CacheStatusStale on a stale one served by stale-if-error,
// stale-while-revalidate or the request's max-stale. To ask whether a response came from the cache, use FromCache and
// IsStale: they don't trust the header.
const (
	CacheStatusHit   = "HIT"
	CacheStatusStale = "STALE"
)

// cacheServed holds, for each response a cache transport built (a fresh, revalidated or stale entry), a weak pointer to
// it and the X-Cache status the cache gave it, HIT or STALE. FromCache and IsStale read it rather than the header, which
// the network can set too. An entry is removed once its response is garbage collected (see markCacheServed).
var cacheServed sync.Map

const (
	defaultRetryWaitMin = 1 * time.Second
	defaultRetryWaitMax = 30 * time.Second
	defaultRetryMax     = 4

	// DefaultTimeout is Client.Timeout in a Client from New.
	DefaultTimeout = 5 * time.Minute

	// DefaultAttemptTimeout is Client.AttemptTimeout in a Client from New.
	DefaultAttemptTimeout = 30 * time.Second

	// DefaultMaxResponseBodySize is Client.MaxResponseBodySize in a Client from New.
	DefaultMaxResponseBodySize = 100 << 20

	// DefaultRetryAfterMax is the longest Retry-After Do will wait out when Client.RetryAfterMax is 0.
	DefaultRetryAfterMax = time.Minute

	respReadLimit = 4096
)

var sharedHTTPClient = sync.OnceValue(newHTTPClient)

var discardLogger = slog.New(slog.DiscardHandler)

const coalesceIdle = time.Second

const pumpChunk = 32 << 10

var codecMagic = []byte("GHC2")

const maxDeltaSeconds = 1 << 31

const defaultIdempotencyHeader = HeaderIdempotencyKey

const maxErrorBody = 64 << 10

// errorBodyReadTimeout bounds reading the last response's body for RetryError.Body, and draining a body nobody reads,
// when the attempt has no AttemptTimeout (see attemptTimer.bodyDeadline).
const errorBodyReadTimeout = 2 * time.Second

var (
	redirectsErrorRe     = regexp.MustCompile(`stopped after \d+ redirects`)
	schemeErrorRe        = regexp.MustCompile(`unsupported protocol scheme`)
	invalidHeaderErrorRe = regexp.MustCompile(`invalid header`)
	// net/http's errors for a request it can never send.
	invalidRequestErrorRe = regexp.MustCompile(`http: (nil Request\.(URL|Header)|no Host in request URL)`)
)

const (
	maxWindows         = 4
	sameWindowSlack    = time.Second
	sameWindowFraction = 8
)

// The types of a Structured Field value (RFC 9651, section 3).
const (
	sfInteger sfKind = iota
	sfDecimal
	sfString
	sfToken
	sfByteSequence
	sfBoolean
	sfDate
	sfDisplayString
	sfInnerList
)

// Structured Field number limits (RFC 9651, section 3.3.1 and 3.3.2).
const (
	sfMaxIntegerDigits = 15
	sfMaxDecimalWhole  = 12
	sfMaxDecimalFrac   = 3
)

// Quota units of the RateLimit header fields draft that count requests. The draft's text says "requests" and its IANA
// table "request".
const (
	rateLimitUnitRequests = "requests"
	rateLimitUnitRequest  = "request"
)

// Parameter keys of the RateLimit field's service limits (draft-12, section 3.1): available quota, effective window,
// cost and partition key; and of earlier drafts (08 to 11): remaining quota and reset.
const (
	rateLimitParamAvailable    = "a"
	rateLimitParamWindow       = "w"
	rateLimitParamCost         = "c"
	rateLimitParamPartitionKey = "pk"
	rateLimitParamRemaining    = "r"
	rateLimitParamReset        = "t"
)

// Parameter keys of RateLimit-Policy items (draft-12, section 2.1); their window and partition key share the keys of
// rateLimitParamWindow and rateLimitParamPartitionKey.
const (
	rateLimitParamQuota     = "q"
	rateLimitParamQuotaUnit = "qu"
)

// rateLimitDimensionMethod is the RateLimit-Partition dimension of the request method (draft-12, section 11.7).
const rateLimitDimensionMethod = "method"

// Keys of the RateLimit field's Dictionary in draft-07.
const (
	rateLimitKeyRemaining = "remaining"
	rateLimitKeyReset     = "reset"
)

// How a HeaderRateLimiter remembers a host's RateLimit-Policy field for responses that leave it out: at most
// maxRememberedPolicies policies, for policyMemoryFactor times the longest policy window, kept between
// minPolicyMemory and maxPolicyMemory. A later RateLimit-Policy field replaces them.
const (
	maxRememberedPolicies = 16
	policyMemoryFactor    = 2
	minPolicyMemory       = time.Minute
	maxPolicyMemory       = 24 * time.Hour
)

// maxRedirects is net/http's limit, which Do keeps when the HTTPClient has no CheckRedirect of its own.
const maxRedirects = 10

var redirectSensitive = map[string]bool{
	HeaderAuthorization:      true,
	HeaderWWWAuthenticate:    true,
	HeaderCookie:             true,
	HeaderCookie2:            true,
	HeaderProxyAuthorization: true,
	HeaderProxyAuthenticate:  true,
	HeaderXAPIKey:            true,
	HeaderAPIKey:             true,
	HeaderXAuthToken:         true,
}

const maxRedirectChain = 1000

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// codecHeader is the fixed part of an entry: magic and version, metadata length, body length, CRC-32C.
const codecHeader = 4 + 4 + 8 + 4

var nat64 = netip.MustParsePrefix("64:ff9b::/96")

// ssrfDialDelay is how long a guard that resolves names itself waits for an address to connect before it tries the next
// as well (RFC 8305 §5).
const ssrfDialDelay = 250 * time.Millisecond

var publicIPv6 = netip.MustParsePrefix("2000::/3") // the only global unicast space allocated.

var nonPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // carrier-grade NAT.
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("168.63.129.16/32"), // Azure's platform endpoint, reachable from its VMs.
	netip.MustParsePrefix("169.254.0.0/16"),   // link-local, cloud metadata.
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),    // documentation.
	netip.MustParsePrefix("192.31.196.0/24"), // AS112 (RFC 7535), answers DNS only.
	netip.MustParsePrefix("192.52.193.0/24"), // AMT relays (RFC 7450).
	netip.MustParsePrefix("192.88.99.0/24"),  // 6to4 relays.
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("192.175.48.0/24"),   // AS112 (RFC 7534), answers DNS only.
	netip.MustParsePrefix("198.18.0.0/15"),     // benchmarking.
	netip.MustParsePrefix("198.51.100.0/24"),   // documentation.
	netip.MustParsePrefix("203.0.113.0/24"),    // documentation.
	netip.MustParsePrefix("224.0.0.0/4"),       // multicast.
	netip.MustParsePrefix("240.0.0.0/4"),       // reserved, broadcast.
	netip.MustParsePrefix("2001::/23"),         // protocol assignments, including Teredo.
	netip.MustParsePrefix("2001:db8::/32"),     // documentation.
	netip.MustParsePrefix("2002::/16"),         // 6to4, which embeds IPv4 addresses.
	netip.MustParsePrefix("2620:4f:8000::/48"), // AS112 (RFC 7534), answers DNS only.
	netip.MustParsePrefix("3fff::/20"),         // documentation.
}

// Header names the client reads, writes or treats specially.
const (
	HeaderAccept                = "Accept"
	HeaderAcceptEncoding        = "Accept-Encoding"
	HeaderAge                   = "Age"
	HeaderAPIKey                = "Api-Key"
	HeaderAuthorization         = "Authorization"
	HeaderB3                    = "B3"
	HeaderBaggage               = "Baggage"
	HeaderCacheControl          = "Cache-Control"
	HeaderConnection            = "Connection"
	HeaderContentEncoding       = "Content-Encoding"
	HeaderContentLength         = "Content-Length"
	HeaderContentLocation       = "Content-Location"
	HeaderContentRange          = "Content-Range"
	HeaderContentType           = "Content-Type"
	HeaderCookie                = "Cookie"
	HeaderCookie2               = "Cookie2"
	HeaderDate                  = "Date"
	HeaderDigest                = "Digest"
	HeaderElasticAPMTraceparent = "Elastic-Apm-Traceparent"
	HeaderETag                  = "ETag"
	HeaderExpect                = "Expect"
	HeaderExpires               = "Expires"
	HeaderGRPCTraceBin          = "Grpc-Trace-Bin"
	HeaderIdempotencyKey        = "Idempotency-Key"
	HeaderIfMatch               = "If-Match"
	HeaderIfModifiedSince       = "If-Modified-Since"
	HeaderIfNoneMatch           = "If-None-Match"
	HeaderIfRange               = "If-Range"
	HeaderIfUnmodifiedSince     = "If-Unmodified-Since"
	HeaderJaegerDebugID         = "Jaeger-Debug-Id"
	HeaderKeepAlive             = "Keep-Alive"
	HeaderLastModified          = "Last-Modified"
	HeaderLocation              = "Location"
	HeaderNewrelic              = "Newrelic"
	HeaderPragma                = "Pragma"
	HeaderProxyAuthenticate     = "Proxy-Authenticate"
	HeaderProxyAuthorization    = "Proxy-Authorization"
	HeaderProxyConnection       = "Proxy-Connection"
	HeaderRange                 = "Range"
	HeaderReferer               = "Referer"
	HeaderReprDigest            = "Repr-Digest"
	HeaderRateLimit             = "RateLimit"
	HeaderRateLimitPartition    = "RateLimit-Partition"
	HeaderRateLimitPolicy       = "RateLimit-Policy"
	HeaderRequestID             = "Request-Id"
	HeaderRetryAfter            = "Retry-After"
	HeaderSentryTrace           = "Sentry-Trace"
	HeaderSetCookie             = "Set-Cookie"
	HeaderSingularityheader     = "Singularityheader"
	HeaderTE                    = "TE"
	HeaderTraceparent           = "Traceparent"
	HeaderTracestate            = "Tracestate"
	HeaderTrailer               = "Trailer"
	HeaderTransferEncoding      = "Transfer-Encoding"
	HeaderUberTraceID           = "Uber-Trace-Id"
	HeaderUpgrade               = "Upgrade"
	HeaderUserAgent             = "User-Agent"
	HeaderVary                  = "Vary"
	HeaderWWWAuthenticate       = "Www-Authenticate"
	HeaderXAmznTraceID          = "X-Amzn-Trace-Id"
	HeaderXAPIKey               = "X-Api-Key"    //nolint:gosec // A header name, not a credential.
	HeaderXAuthToken            = "X-Auth-Token" //nolint:gosec // A header name, not a credential.
	HeaderXCache                = "X-Cache"
	HeaderXCloudTraceContext    = "X-Cloud-Trace-Context"
	HeaderXCorrelationID        = "X-Correlation-Id"
	HeaderXDynatrace            = "X-Dynatrace"
	HeaderXHoneycombTrace       = "X-Honeycomb-Trace"
	HeaderXIdempotencyKey       = "X-Idempotency-Key"
	HeaderXOTSpanContext        = "X-Ot-Span-Context"
	HeaderXRequestID            = "X-Request-Id"
	HeaderXSpanID               = "X-Span-Id"
	HeaderXTraceID              = "X-Trace-Id"
)

// Prefixes and suffixes of the names of families of headers.
const (
	headerPrefixRateLimit        = "RateLimit-"
	headerPrefixXRateLimit       = "X-RateLimit-"
	headerPrefixXRateLimitDashed = "X-Rate-Limit-"
	headerPrefixXB3              = "X-B3-"
	headerPrefixXDatadog         = "X-Datadog-"
	headerPrefixXInstana         = "X-Instana-"
	headerPrefixOTTracer         = "Ot-Tracer-"
	headerPrefixOTBaggage        = "Ot-Baggage-"
	headerPrefixUberctx          = "Uberctx-"
	headerPrefixContent          = "Content-"
	headerSuffixRemaining        = "Remaining"
	headerSuffixReset            = "Reset"
	headerSuffixResetAfter       = "Reset-After"
)

// maxRateLimitHold is the longest one response can hold a host back in a HeaderRateLimiter by default (see
// WithMaxHold): a pause (Retry-After) or a quota window's reset further off is cut to it, so a hostile or broken
// server can't limit a host for the life of the process.
const maxRateLimitHold = 24 * time.Hour

// memEntryOverhead is what a MemoryCache counts towards WithMaxBytes for each entry besides its contents: roughly the
// CachedResponse, its list element and its map slot.
const memEntryOverhead = 256

// maxResetJitter bounds how long past a quota reset or a pause's end a held request may wait (see resetJitter).
const maxResetJitter = 2 * time.Second

// maxRateLimitFieldBytes is the largest RateLimit, RateLimit-Policy or RateLimit-Partition field a HeaderRateLimiter
// reads; a larger one is ignored, as a malformed one is.
const maxRateLimitFieldBytes = 64 << 10

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
	protoHTTP11 = "HTTP/1.1"
)
