package resilient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"weak"
)

// CachedResponse is a stored response and its validators. It never holds request header values: a Vary variant is
// found by its key, which carries only a SHA-256 hash of the values that selected it.
type CachedResponse struct {
	ETag string
	// LastModified is the validator from the Last-Modified header, or "" if there was none.
	LastModified string

	// StatusCode is the stored response's status: any final status but 206 and 304 (see NewCacheTransport); 0 marks a
	// Vary marker, which is never served. Cache backends must persist it.
	StatusCode int

	Header   http.Header
	Body     []byte
	StoredAt time.Time
	// RequestTime is when the request that produced the response was sent.
	RequestTime time.Time

	// VaryFields is set only on a Vary marker entry (no body): the header names the stored variants are selected by.
	VaryFields []string

	// Generation ties the variants of a response that varies to their Vary marker: a marker's is random, chosen when
	// the marker is created, and a variant's is that of the marker it was stored under. A variant is served only while
	// its marker, with the same Generation, is stored, so that deleting the marker (an invalidation, a purge) leaves
	// every variant stored under it unreachable for good. It is empty on other entries. Cache backends must persist it:
	// one that drops it never serves a variant.
	Generation string

	// URLGeneration ties the entry to the generation record of its URL: it is the record's Generation when the entry
	// was stored. An entry is served only while its URL's record is there with that Generation, so that deleting the
	// record (an invalidation, a purge, an eviction) leaves every entry stored for the URL unreachable for good,
	// whatever request headers it was stored under: a record created afterwards has a new random Generation. An entry
	// without one, as earlier releases stored, is never served. Cache backends must persist it: one that drops it
	// serves nothing.
	URLGeneration string

	// MarkedStale is set when a HEAD showed that the stored response no longer describes the resource (RFC 9111
	// §4.3.5): the entry is then never fresh, but it is still validated, and served stale where that is allowed. A
	// validation (304) clears it. Cache backends should persist it. A release without the field ignores it, so during a
	// rolling deploy or a downgrade that shares a DiskCache or RedisCache, an older binary may serve a marked entry as
	// fresh.
	MarkedStale bool

	// Uncompressed records that Go transparently decompressed the original response (see http.Response.Uncompressed);
	// Body holds the decoded bytes. Cache backends should persist it.
	Uncompressed bool
}

// Clone returns a deep copy of r.
func (r *CachedResponse) Clone() *CachedResponse {
	c := *r
	c.Header = r.Header.Clone()
	c.Body = bytes.Clone(r.Body)
	c.VaryFields = slices.Clone(r.VaryFields)

	return &c
}

func stripUncacheable(h http.Header) {
	for _, name := range uncacheableHeaders {
		h.Del(name)
	}

	for name := range h {
		if isRateLimitHeader(name) {
			delete(h, name)
		}
	}
}

func isExchangeHeader(name string) bool {
	return http.CanonicalHeaderKey(name) == HeaderSetCookie || isRateLimitHeader(name)
}

func isRateLimitHeader(name string) bool {
	return strings.EqualFold(name, HeaderRetryAfter) || strings.EqualFold(name, HeaderRateLimit) ||
		hasPrefixFold(name, headerPrefixRateLimit) ||
		hasPrefixFold(name, headerPrefixXRateLimit) ||
		hasPrefixFold(name, headerPrefixXRateLimitDashed)
}

func hasPrefixFold(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// WithCacheKeyFunc replaces DefaultCacheKey. f is also applied to the request the transport beneath the cache reports
// sending (without the header fields the cache added), and must give the same key for it unless that transport changed
// something f keys on: a different key turns the cache off (see NewCacheTransport).
//
// Invalidation doesn't depend on f: the generation record that every entry is stored under, and that an unsafe request
// or Client.PurgeCache deletes, is kept per scheme, host and path, without the query (see NewCacheTransport), whatever
// f keys on. So an f that keys on less of the query than the URL has (one that drops a presigned URL's signature, say)
// shares entries between the queries it maps to one key, as it should; but an f that maps requests for different paths
// or hosts to one key gains nothing: the entry stored for one is a miss for the others, which replace it with their
// own, each time. f must not return keys starting with "url-generation ", which the records use.
func WithCacheKeyFunc(f func(*http.Request) string) CacheOption {
	return func(t *cacheTransport) { t.keyFunc = f }
}

// WithMaxBodySize sets the largest body that will be stored (default 10 MiB; <= 0 means no limit).
func WithMaxBodySize(n int64) CacheOption {
	return func(t *cacheTransport) { t.maxBodySize = n }
}

// WithCacheBackendTimeout bounds every call the cache transport makes to its Cache (Get, Set, Delete, and Add and Renew
// where it has them) to d (default 1s; <= 0 means no limit beyond the request's context). The cache fails open: a call
// that times out or fails is logged and treated as a miss, or as a store or delete that did not happen, and the request
// goes on. Get runs under the request's context, and is also bounded to half of what remains of the request's deadline
// or of Client.AttemptTimeout, whichever ends first, so that a slow backend leaves the request time to use the network.
// Set and Delete run under a context without the request's cancellation (the caller may cancel as soon as it has read
// the body), so d is all that bounds them. Set runs when the caller reads the end of the body, so a slow backend delays
// that Read, or Close, by up to 3d: the Get of its URL's generation record, the record's renewal (see RedisExpirer) and
// the Set are each bounded by d; for a response that varies, the Get of its Vary marker and the marker's Set (or
// renewal) add up to 2d more. A GET that goes to the network after a lookup found no record for its URL first creates
// one, with Add (or Set), which delays sending it by up to d, or up to 3d when Add finds a record there, which is then
// read, and replaced with Set if it reads as a miss; and when its response won't be stored, the record is deleted
// before the response is returned, which delays it by up to d more. A response whose lookup failed or timed out is not
// stored at all, since the URL's generation could not be read for the store to compare with, and a 200 among them
// deletes what may be stored, in the background (see NewCacheTransport). The bound works through the context passed to
// the Cache, which implementations must honour.
//
// A call runs past its budget when it runs into d, or a Get into its share of the request's deadline (not when the
// request's own context ends it), including when the backend ignores the context and returns late, even successfully.
// Three such calls in a row, with none finishing within its budget in between, put the backend in a cool-off of 5s,
// logged once as it starts and once as it ends, in which Gets are misses and Sets are skipped without calling it, so a
// dead backend costs three timeouts every 5s rather than one per request. A backend that is slow for some calls only
// (one key, or Sets but not Gets) never cools off, since the calls that finish in time reset the count; each slow call
// costs up to d. Renewals of Vary markers and URL generation records (see CacheRenewer) are also counted apart, so
// that three renewals in a row that run past their budget start a cool-off whatever the Gets and Sets between them do.
// Deletes are still made, bounded by d: a response that removes an entry (see NewCacheTransport) deletes the key the
// entry would be stored under even when the lookup was skipped or failed, since the entry may be there all the same;
// for a resource that varies, that is its Vary marker, which makes all of its variants unreachable. Such a delete runs
// in the background, so that it doesn't hold up the response; at most 16 run at once, and past that one is dropped
// and logged. An invalidation's delete of a URL generation record in a cool-off runs in the background too, but is
// never dropped (it is made at once when no slot is free), and until it is done nothing for the URL is served or
// stored. The first call after the cool-off tries the backend again.
func WithCacheBackendTimeout(d time.Duration) CacheOption {
	return func(t *cacheTransport) { t.timeout = d }
}

// WithCacheLogger sets the logger used to report cache backend errors.
func WithCacheLogger(l *slog.Logger) CacheOption {
	return func(t *cacheTransport) {
		if l != nil {
			t.logger = l
		}
	}
}

// DefaultCacheKey keys on everything a request sends that can change the response: the method, the URL (without any
// #fragment), the Host when it overrides the URL's host, and a SHA-256 fingerprint of the request headers. The scheme
// and host are matched case-insensitively and a default port (:80, :443) is ignored, so every spelling of an origin
// shares an entry. Header names are matched case-insensitively, as on the wire. Keys never contain header values, so credentials sent in headers
// (Authorization, Cookie, API key headers) never appear in them, but the URL is kept as is: userinfo (user:password@,
// which [http.Client] also leaves in the URL it hands the transport) and query parameters such as ?api_key= are part of
// the key. DiskCache, RedisCache and EncodeCachedResponse store only a SHA-256 of the key; MemoryCache, a custom
// WithCacheKeyFunc, and third-party Cache implementations see the key itself, and must not log or persist it if URLs
// may carry secrets.
//
// Every header is keyed except these: the conditional headers and Range, which the cache manages itself (If-None-Match,
// If-Modified-Since, If-Match, If-Unmodified-Since, If-Range, Range); request directives (Cache-Control, Pragma); and
// per-request tracing and correlation IDs (Traceparent, Tracestate, Baggage, Sentry-Trace, B3, X-B3-*, X-Datadog-*,
// X-Amzn-Trace-Id, X-Cloud-Trace-Context, Uber-Trace-Id, Uberctx-*, Jaeger-Debug-Id, Ot-Tracer-*, Ot-Baggage-*,
// X-Ot-Span-Context, Grpc-Trace-Bin, Newrelic, Elastic-Apm-Traceparent, X-Dynatrace, Singularityheader, X-Instana-*,
// X-Honeycomb-Trace, X-Trace-Id, X-Span-Id, X-Request-Id, Request-Id, X-Correlation-Id, Idempotency-Key). Requests
// differing in any other header never share an entry; use WithCacheKeyFunc to key on less.
//
// A HEAD is looked up under the key of the same request as a GET, since it is answered from the stored GET response.
//
// Only what the cache receives can be keyed. Credentials that a transport beneath the cache adds are invisible to it:
// the cache detects that and turns itself off (see NewCacheTransport). Add them with Middleware instead.
func DefaultCacheKey(req *http.Request) string {
	key := req.Method + " " + cacheTarget(req)
	if fp := headerFingerprint(req.Header); fp != "" {
		sum := sha256.Sum256([]byte(fp))
		key += " h:" + hex.EncodeToString(sum[:])
	}

	return key
}

// urlGenerationKey returns the key of the generation record of req's URL (see CachedResponse.URLGeneration): its
// scheme, host and path, followed by the Host when it overrides the URL's host, whatever the key function. The query,
// user info and #fragment are left out, so that one record covers every query of a path: a key function that keys on
// less than the URL (one that drops a presigned URL's signature, say) still gets hits, and an invalidation reaches the
// entries of every query of its path, which costs refetches, never a stale hit. An empty path is "/", as it is sent.
func urlGenerationKey(req *http.Request) string {
	u := *req.URL

	u.User, u.RawQuery, u.ForceQuery, u.Fragment, u.RawFragment = nil, "", false, "", ""
	if u.Path == "" && u.RawPath == "" && u.Opaque == "" {
		u.Path = "/"
	}

	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = normaliseHost(u.Scheme, u.Host)

	target := urlGenerationKeyPrefix + u.String()
	if host := normaliseHost(u.Scheme, req.Host); req.Host != "" && host != u.Host {
		target += " host:" + host
	}

	return target
}

// normaliseHost returns host (a host, and optionally a port) as every spelling of its origin has it: the host in lower
// case, without the scheme's default port. Different spellings of an origin then share a URL generation record, as
// sameOrigin treats them alike.
func normaliseHost(scheme, host string) string {
	u := url.URL{Scheme: scheme, Host: host}

	name, port := strings.ToLower(u.Hostname()), u.Port()
	if port == "" || port == effectivePort(&url.URL{Scheme: scheme}) {
		if strings.Contains(name, ":") {
			return "[" + name + "]"
		}

		return name
	}

	return net.JoinHostPort(name, port)
}

// cacheTarget returns req's URL without any #fragment, which is never sent, followed by the Host when it overrides the
// URL's host. The scheme and host are normalised as urlGenerationKey's are (see normaliseHost), so that every spelling
// of an origin shares an entry; a URL already in that form is unchanged.
func cacheTarget(req *http.Request) string {
	u := *req.URL
	u.Fragment, u.RawFragment = "", ""
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = normaliseHost(u.Scheme, u.Host)

	target := u.String()
	if host := normaliseHost(u.Scheme, req.Host); req.Host != "" && host != u.Host {
		target += " host:" + host
	}

	return target
}

func unkeyedHeader(canonical string) bool {
	if unkeyedHeaders[canonical] {
		return true
	}

	for _, p := range unkeyedPrefixes {
		if strings.HasPrefix(canonical, p) {
			return true
		}
	}

	return false
}

func headerFingerprint(h http.Header) string {
	groups := make(map[string][]string) // canonical name -> raw spellings.

	for raw, values := range h {
		if len(values) == 0 {
			continue // not sent.
		}

		if name := http.CanonicalHeaderKey(raw); !unkeyedHeader(name) {
			groups[name] = append(groups[name], raw)
		}
	}

	var b strings.Builder

	for _, name := range slices.Sorted(maps.Keys(groups)) {
		raws := groups[name]
		slices.Sort(raws)

		var values []string
		for _, raw := range raws {
			values = append(values, h[raw]...)
		}

		b.WriteString(strconv.Itoa(len(name)) + ":" + name + ":" + strconv.Itoa(len(values)))

		for _, v := range values {
			b.WriteString(":" + strconv.Itoa(len(v)) + ":" + v)
		}

		b.WriteByte('\n')
	}

	return b.String()
}

// FromCache reports whether resp was served by this package's cache transport (WithETagCache or NewCacheTransport): a
// fresh entry, one revalidated by a 304, or a stale one, which the cache marks X-Cache: HIT or STALE. Like every cache
// signal of this package it is opt-in: without a cache transport in the chain it is always false. It never trusts a
// header: the cache records each response it builds, so a server's or an upstream proxy's X-Cache: HIT makes it false,
// whether or not a cache is configured. The record follows the *[http.Response] itself, through Client.Do,
// StandardClient, [http.Client] redirects, coalescing (WithCoalescing) and middleware that replaces its Request, Header
// or Body; a response a middleware builds anew, even with the cache's X-Cache copied, is not the cache's. The cache's
// 504 for Cache-Control: only-if-cached is not from the cache either. There is deliberately no way to mark a response
// built by hand: to test code that handles cache answers, serve them through a real cache, such as WithETagCache with
// a NewMemoryCache in front of an [httptest.Server]. With one cache transport stacked above another,
// an answer of the lower one stays FromCache although the upper one removes its X-Cache, as it does from every response
// it gets from below.
func FromCache(resp *http.Response) bool {
	return cacheServedStatus(resp) != ""
}

// IsStale reports whether resp is a stale entry this package's cache transport served because of stale-if-error,
// stale-while-revalidate or the request's max-stale, which it marks X-Cache: STALE. As with FromCache, a server's
// X-Cache: STALE never makes it true.
func IsStale(resp *http.Response) bool {
	return cacheServedStatus(resp) == CacheStatusStale
}

// markCacheServed records that the cache built resp, with the X-Cache status it gave it (see FromCache). The record
// holds a weak pointer to resp, so it doesn't keep resp alive, and goes once resp is garbage collected.
func markCacheServed(resp *http.Response, status string) {
	key := weak.Make(resp)
	cacheServed.Store(key, status)
	runtime.AddCleanup(resp, func(k weak.Pointer[http.Response]) { cacheServed.Delete(k) }, key)
}

// cacheServedStatus returns the X-Cache status the cache gave resp when it built it, or "" if it didn't build it.
func cacheServedStatus(resp *http.Response) string {
	if resp == nil {
		return ""
	}

	v, _ := cacheServed.Load(weak.Make(resp))
	s, _ := v.(string)

	return s
}

// WithFreshness serves fresh entries (max-age / Expires, or WithHeuristicFreshness) without the network. As RFC 9111
// §4.2.1 asks, an invalid max-age (negative, or not a number) makes the response stale, without looking at Expires; of
// several max-age directives the first counts; and a value too large to represent counts as 2^31 seconds. s-maxage is
// for shared caches and ignored. Of the request's Cache-Control directives, no-cache and no-store are honoured,
// max-age=n limits the age of a fresh entry, and min-fresh=n wants one that stays fresh at least n seconds longer; with
// max-age or min-fresh, stale-while-revalidate does not apply. max-stale (RFC 9111 §5.2.1.2) serves a stale entry
// without the network, as X-Cache: STALE (see IsStale): stale by any amount, or, as max-stale=n, by at most n seconds,
// with a request max-age still bounding its age; never with min-fresh or no-cache, or for a response with
// must-revalidate or no-cache. Without WithFreshness, max-stale is honoured only with only-if-cached.
func WithFreshness() CacheOption {
	return func(t *cacheTransport) { t.freshness = true }
}

// WithStaleIfError serves a stale entry when revalidating fails (a transport error, or 500/502/503/504) and it is stale
// by no more than the response's stale-if-error, or d when the response has none. d applies to a stored 200 alone: an
// entry of another status (a 404, a 301) is served stale only within its own stale-if-error, since the origin, not
// the client, should say how long such an answer outlives its freshness. Never for responses with must-revalidate or
// no-cache, or when the caller's own context ended.
func WithStaleIfError(d time.Duration) CacheOption {
	return func(t *cacheTransport) { t.sieEnabled, t.sieDefault = true, max(d, 0) }
}

// WithStaleWhileRevalidate serves a stale entry at once when it is stale by no more than the response's
// stale-while-revalidate (or d, for a stored 200 alone, as with WithStaleIfError), and refreshes it in the background
// (one request per key, 30s timeout). It implies WithFreshness. A panic in the refresh (in the transport beneath or the
// backend) is recovered and logged (see WithCacheLogger), since no caller is waiting for it.
func WithStaleWhileRevalidate(d time.Duration) CacheOption {
	return func(t *cacheTransport) { t.swrEnabled, t.swrDefault, t.freshness = true, max(d, 0), true }
}

// WithHeuristicFreshness gives a response without an explicit expiration time (max-age, s-maxage or Expires, valid or
// not) a heuristic freshness lifetime, as RFC 9111 §4.2.2 allows: fraction of the time between its Last-Modified and
// its Date, at most max, served without the network as X-Cache: HIT. A fraction outside (0, 1] means 0.1, the RFC's
// "typical setting", and a max <= 0 means 24h, the age past which RFC 7234 had a cache warn that its heuristic was
// stale (Warning 113): a resource unchanged for a year is then still checked daily. It applies only to a heuristically
// cacheable status (200, 203, 204, 300, 301, 308, 404, 405, 410, 414 and 501; RFC 9110 §15.1) or a response marked
// public, never with no-cache, and, as RFC 9111 notes RFC 2616's ban was never widely implemented, also to URLs with a
// query. must-revalidate does not prevent it: it forbids serving the entry once stale, which no heuristic changes.
// A heuristically cacheable error counts too: a static 404 or 410 page with an old Last-Modified becomes fresh for up
// to max, so a resource created at that URL in the meantime is not fetched until then (send Cache-Control: no-cache
// from the origin to prevent it). Such a lifetime matters only for serving without the network, so
// WithHeuristicFreshness implies WithFreshness.
func WithHeuristicFreshness(fraction float64, max time.Duration) CacheOption {
	if !(fraction > 0 && fraction <= 1) { // NaN too.
		fraction = defaultHeuristicFraction
	}

	if max <= 0 {
		max = defaultHeuristicMax
	}

	return func(t *cacheTransport) { t.heuristic, t.freshness = heuristic{fraction: fraction, max: max}, true }
}

func hasAny(h http.Header, names []string) bool {
	for _, name := range names {
		if h.Get(name) != "" {
			return true
		}
	}

	return false
}

func parseDigits(s string) (int64, bool) {
	if s == "" || strings.TrimLeft(s, "0123456789") != "" {
		return 0, false
	}

	n, err := strconv.ParseInt(s, 10, 64)

	return n, err == nil
}

// WithCoalescing merges concurrent identical GET requests (same method, URL and headers) that reach the network into
// one request. Every caller gets the response headers as soon as they arrive. A body with a known length up to the
// cache's MaxBodySize (10 MiB if unlimited), or one Go decompressed, is read once and shared: each caller reads it at
// its own pace, and a caller more than MaxBodySize behind the others pauses the download until it reads, closes the
// body, or its context ends. If it goes a second without reading while another caller waits for more (for example, the
// bodies are read one after another in one goroutine), it is dropped: its next Read fails and the others carry on. Any
// other body (larger, unknown length, text/event-stream), or a response carrying Set-Cookie, goes to one caller, and
// the others send their own requests. If the transport beneath changed the request's headers or Host in a way that
// DefaultCacheKey or the WithCacheKeyFunc key notices, the response goes only to the caller that started it and the
// others send their own. A
// caller's context, Timeout or Request.Cancel ends only its own wait and reads; the shared request is cancelled once
// every caller has closed its body or given up. A shared body is read only once a caller reads it or closes it unread.
// Closed unread, it is drained as net/http drains a body closed early (one of up to 256 KiB or unknown length, for up
// to 50ms) so that its connection can be reused; but when every caller gives up on it with its context already ended,
// as Do does with a 5xx, it isn't read, and its connection is dropped (see Client.DoRequest). So, as with net/http, a
// body that is neither read nor closed holds its connection, and the goroutines sharing it, until it is closed or its
// callers' contexts end. Callers that arrive after the headers, and requests with an Upgrade header, send their own
// requests. A panic in the transport beneath is recovered and panics again in every caller waiting for that request;
// one while reading a shared body fails each reader's Read with an error carrying it. A [runtime.Goexit] in the transport
// beneath fails that request with an error for every caller waiting for it, and one while reading a shared body fails
// each reader's Read with an error.
func WithCoalescing() CacheOption {
	return func(t *cacheTransport) { t.coalesce = true }
}

type cacheBypassKey struct{}

// ContextWithoutCache returns a copy of ctx with which a request skips the cache: it is neither answered from nor
// stored in it, nor coalesced with others (WithCoalescing), and, if unsafe, invalidates nothing; its Cache-Control,
// only-if-cached included, goes to the origin untouched. It works wherever the request's context reaches the cache
// transport: Client.Do, DoRequest, the shortcut methods with a context, StandardClient and NewCacheTransport alike. A
// request the circuit breaker or the rate limiter refuses is not answered from the cache either. Added by a middleware
// to a request that had only-if-cached when Do sent it, it gets the cache's 504 instead (see WithETagCache).
func ContextWithoutCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, cacheBypassKey{}, true)
}

func bypassingCache(ctx context.Context) bool {
	b, _ := ctx.Value(cacheBypassKey{}).(bool)
	return b
}

type cachePurgeKey struct{}

// PurgeCache makes every stored response for req's URL's path unreachable, with any query (a purge of /x?a reaches /x?b
// too), whatever request headers (Accept, Authorization, and any other DefaultCacheKey keys) it was stored under, as an
// unsafe request does (see NewCacheTransport): it deletes the URL's generation record, and stops any store of a
// response to a GET of the URL in flight in this Client. It also deletes the stored response that a GET for req's URL,
// with req's headers, would be answered from: its entry, or, for a response that varies, its Vary marker and the
// variant req's headers select; and, when req has headers that describe content (Content-*, Digest, Expect,
// Repr-Digest, Trailer, Transfer-Encoding), the response a GET without them would be answered from. req's method and
// body are ignored, so req may be the request that changed the resource. The GET is prepared as Do prepares a request
// (BaseURL, Client.Header) and goes through Middleware, so it is keyed with the identity a middleware such as
// BearerAuth adds, and with the HTTPClient's Jar cookies; it is never sent, and nothing beneath the cache sees it. The
// backend calls are bounded by the cache's backend timeout and req's context.
//
// It returns an error wrapping ErrNoCache if the Client has no cache, the backend's errors, or an error if a middleware
// did not pass the request on to the cache.
func (c *Client) PurgeCache(req *http.Request) error {
	hc := c.httpClient()
	if _, ok := hc.Transport.(*cacheTransport); !ok {
		return fmt.Errorf("client: PurgeCache: %w", ErrNoCache)
	}

	preq, err := c.prepare(&Request{Request: invalidationRequest(req.Context(), req, req.URL)})
	if err != nil {
		return err
	}

	done := make(chan error, 1)
	ctx := context.WithValue(preq.Context(), cachePurgeKey{}, done)

	resp, err := c.sendOffline(hc, preq.Request.WithContext(ctx), false)
	if resp != nil {
		drainBody(resp.Body)
	}

	select {
	case perr := <-done:
		return perr
	default:
	}

	if err == nil {
		err = errors.New("no error")
	}

	return fmt.Errorf("client: PurgeCache: the request did not reach the cache: %w", err)
}

// ClearCache removes every stored response, if the cache's backend implements CacheClearer; if it doesn't, it returns
// an error wrapping [errors.ErrUnsupported]. It returns an error wrapping ErrNoCache if the Client has no cache.
// Responses whose bodies are being read while it runs may be stored after it returns.
func (c *Client) ClearCache(ctx context.Context) error {
	ct, ok := c.httpClient().Transport.(*cacheTransport)
	if !ok {
		return fmt.Errorf("client: ClearCache: %w", ErrNoCache)
	}

	clearer, ok := ct.cache.(CacheClearer)
	if !ok {
		return fmt.Errorf("client: ClearCache: %T does not implement CacheClearer: %w", ct.cache, errors.ErrUnsupported)
	}

	return clearer.Clear(ctx)
}
