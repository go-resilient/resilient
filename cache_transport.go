package resilient

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type cacheTransport struct {
	next http.RoundTripper
	// next without the coalescer, for requests the cache has stopped vouching for.
	direct http.RoundTripper

	cache       Cache
	keyFunc     func(*http.Request) string
	maxBodySize int64
	// bounds each backend call; <= 0 means none.
	timeout time.Duration

	logger *slog.Logger
	now    func() time.Time

	freshness  bool
	sieEnabled bool
	sieDefault time.Duration
	swrEnabled bool
	swrDefault time.Duration
	coalesce   bool
	heuristic  heuristic

	// bypass is set, for good, once the transport beneath was seen sending a request whose key differs from the one
	// looked up (see changedBelow).
	bypass atomic.Bool

	// downUntil is the time, in Unix nanoseconds by now, until which the backend is skipped after
	// cacheBackendCoolOffAfter consecutive calls ran past their budget; 0 while it is in use (see backendDown).
	downUntil atomic.Int64

	// overruns counts the consecutive backend calls that ran past their budget (see checkTimeout).
	overruns atomic.Int32

	// renewOverruns counts the consecutive marker renewals that ran past their budget (see renew).
	renewOverruns atomic.Int32

	mu           sync.Mutex
	revalidating map[string]bool
	// background revalidations and deletes.
	wg sync.WaitGroup

	// epochs holds, for each stripe of URLs (see urlStripe), the number of invalidations this transport has started for
	// them; pending, the number of those whose record delete is still running in the background.
	epochs  [urlStripes]atomic.Uint64
	pending [urlStripes]atomic.Int32
	// stores holds, for each stripe of URLs, the number of responses this transport has stored for them, so that a store
	// can tell whether another entry for its URL may have been stored since its request was looked up (see store).
	stores [urlStripes]atomic.Uint64

	stripeSeed maphash.Seed

	// deleting holds a slot for each background delete in flight (see deleteInBackground); dropping reports that one
	// was dropped because none was free, so that the warning is logged once until a slot frees.
	deleting chan struct{}

	dropping atomic.Bool
}

// NewCacheTransport returns a RoundTripper that caches GET responses as a private RFC 9111 cache: it revalidates with
// If-None-Match / If-Modified-Since and serves the stored response, with its stored status, on 304 (whose header fields
// update the stored ones, as RFC 9111 §3.2 says, except Content-Length, Content-Range and Content-Encoding, which
// describe the stored bytes, hop-by-hop and per-exchange fields such as Set-Cookie, and X-Cache), and, with the
// matching options, serves fresh or stale entries without the network. A nil next uses [http.DefaultTransport]. A nil
// cache disables caching: next is returned as is.
//
// GETs and HEADs with a body are passed to next untouched. Entries are keyed on the request the cache receives (see
// DefaultCacheKey), so credentials must be added above it, with Middleware, not by next: when next sends a request
// whose key differs from the one the cache used (it reports the request it sent as resp.Request, as [http.Transport]
// does), that response is not stored or validated against an entry, and the cache logs one warning and passes every
// later request straight to next, without coalescing. A next that adds credentials and leaves resp.Request nil can't be
// detected, so it must not be used with WithCoalescing or a cache shared between identities.
//
// A final response of any status but 206 and 304 may be stored (RFC 9111 §3) if its status is heuristically cacheable
// (200, 203, 204, 300, 301, 308, 404, 405, 410, 414, 501; RFC 9110 §15.1) or it has max-age, Expires or public: a 404
// or a 301 as well as a 200, and a 503 with max-age. It also needs a validator (ETag or Last-Modified), unless
// WithFreshness is given and its max-age or Expires gives it a lifetime: without WithFreshness every answer is
// revalidated, which needs a validator. A response with must-understand is stored only with a status the cache knows
// (net/http has a name for), and it does not override no-store (RFC 9111 §5.2.2.3 makes that a SHOULD for caches that
// implement the status's caching rules). A response with no-store, Set-Cookie or Vary: * is never stored, nor is a 206
// (partial content is not stored). A Range request is answered from a stored 200 alone, and passes any other entry by
// unvalidated. A cached redirect is followed by the [http.Client] above the cache as any other, so its CheckRedirect (and
// a Client's SensitiveHeaders and RedirectPolicy) still applies to every hop.
//
// A HEAD is answered from the stored GET response, looked up under the GET's key, as a GET would be (fresh, revalidated
// with a conditional HEAD, or stale), with its header fields and no content (RFC 9111 §4.3.5, RFC 9110 §9.3.2); a HEAD
// response is never stored. A 200 to a HEAD that has an ETag, Last-Modified or Content-Length freshens the stored GET
// 200 with its header fields, but not its ETag, when each of those it has matches the stored one (ETags compared
// weakly), and otherwise marks it stale (CachedResponse.MarkedStale), so that it is validated before it is used again,
// though stale-if-error may still serve it. A HEAD that freshened the stored GET is answered from it, as a 304 is
// (X-Cache: HIT). A HEAD with none of them, or any status but 200, leaves the stored GET alone.
//
// Servers give each content coding of a resource its own ETag and length, and Go's transport asks for gzip, and decodes
// it, on GETs alone. So a HEAD sent for a stored GET that it decoded (Uncompressed) asks for gzip too, with
// Accept-Encoding: gzip, a header of the cache's own like its validators (it is neither keyed nor seen as a change
// below the cache), and its ETag is compared with the stored one; its Content-Length is not, as Go's transport drops
// the gzip length from the GET it decodes. The caller, who asked a plain HEAD, never sees the gzip representation's
// header fields: a HEAD that freshened the entry is answered from it, and any other response loses its
// Content-Encoding: gzip and Content-Length, and is Uncompressed, as the GET's was. A stored GET with Content-Encoding
// was sent with the caller's own Accept-Encoding, a keyed header, so the HEAD carries the same and both are compared. A
// HEAD answered in another coding than the stored GET's (a server that ignores Accept-Encoding on HEADs, or a key
// function that doesn't key it) describes another representation: an ETag or length that alone differs leaves the
// stored GET alone. A 304 or a HEAD whose header fields would make the freshened entry unstorable (no-store, Vary: *)
// deletes it instead.
//
// A response is stored once the caller has read its body: to [io.EOF], or, when its length is known (Content-Length),
// up to that length before closing it. A body of unknown length closed before [io.EOF] is not stored (Close never reads
// on to find its end), and neither is one whose Read returned an error. The Read or Close that completes the body
// stores it, so that call may block on the backend: on the Get of its URL's generation record, that record's renewal
// (see CacheRenewer), and its Set, for up to three times the backend timeout, or, for a response that varies, also on
// the Get of its Vary marker and the marker's Set or renewal, for up to five times the backend timeout.
//
// A response that is stored replaces the entry for its key, whatever either's status: a 404 with a validator replaces a
// stored 200. One that can't be stored removes the entry instead if it is a 200 (one carrying Set-Cookie, say) or a
// status that says the entry no longer describes the resource: 404, 410, 401, 403, or a redirect (300, 301, 302, 303,
// 307, 308); the entry is then never served again, not even stale. Other statuses (400, 407, 408, 416, 421, 425, 429,
// 5xx and any unknown one) keep it. A response other than a 200 to a Range request neither replaces nor removes it.
// Cache-Control: private does not prevent storing, because this is a private cache: only sharing one between users
// whose requests differ in no keyed header would make that unsafe, so don't. Nor does it make a status storable,
// although RFC 9111 §3 would allow that: some frameworks send it on every response, errors included.
//
// A non-error response (2xx or 3xx) to an unsafe request (any method but GET, HEAD, OPTIONS and TRACE) invalidates
// every entry stored for its URL, and for the URLs of its Location and Content-Location headers that have the same
// origin (RFC 9111 §4.4), before it is returned, whatever request headers each entry was stored under: a POST without
// the Accept: application/json a GET from NewJSONRequest carried, or with another Authorization or Accept-Language,
// invalidates that GET's entry too. The backend need not list its keys. Each URL's scheme, host and path (with the Host
// when it overrides the URL's, but not the query, whatever the key function) that has entries has a generation record
// with a random Generation, and every entry is stored with the Generation of its URL's record
// (CachedResponse.URLGeneration). An entry is served only while its URL's record is there with that Generation: an
// invalidation deletes the record (and the entries it can find by key, as a GET with the unsafe request's headers would
// find them and as one without the headers that describe its content: Content-*, Digest, Expect, Repr-Digest, Trailer
// and Transfer-Encoding), and a record created afterwards has a new Generation, which no entry stored before has. So a
// lost record (evicted, expired) only costs misses, never a stale hit, and so do entries without a URLGeneration,
// stored by earlier releases of this package: the cache starts cold once after an upgrade. As the record leaves the
// query out, an unsafe request to one query of a path invalidates the entries of every query of it: a refetch, which
// lets a key function that drops part of the query (see WithCacheKeyFunc) share entries across the queries it merges.
//
// A GET sent to the origin first makes sure that its URL has a record, creating one if not (with CacheAdder.Add, if
// the backend has it, so that it never replaces another process's), and its response is stored only if that record is
// still there, with the same Generation, when it is: a GET in flight across an invalidation, or across the loss of its
// record, stores nothing. Within one transport, an invalidation also stops every store of its URL that was looked up
// before it, whatever happens to the record (a delete that fails, a record created again meanwhile), and, with
// WithCoalescing, a request looked up after it never shares the response of one sent before. A GET whose response
// won't be stored deletes the record it created before it returns the response, so that records are kept for cached
// URLs alone (a body never read to its end leaves one), and an unsafe request to a URL with no record writes nothing.
//
// When the record can't be read or created (an error, a timeout, a cool-off), the cache fails safe: nothing stored for
// the URL is served or stored, and a 200 that the lookup couldn't compare with what may be stored deletes that, in the
// background, since it may be older. An invalidation whose delete of the record fails leaves the entries stored under
// it servable: the failure is logged, or returned by Client.PurgeCache. In a cool-off, an invalidation deletes the
// record in the background; until that delete is done, this transport neither serves nor stores anything for the URL.
//
// This costs, in backend calls: a hit, one Get more than before (the record, read at the same time as the entry, so
// that it adds no latency); a miss, the Get of the record, an Add of it when there is none, and its Get again as the
// response is stored, plus a renewal of it if the backend is a CacheRenewer, or, if the response won't be stored, a
// Delete of the record it added; an unsafe request, one Delete per target URL. A request that its own header fields
// keep from being stored (Cache-Control: no-store, a body, a conditional of the caller's) bypasses the cache, records
// included, but a GET whose response turns out not to be storable (no-store, Set-Cookie) costs the Add and the Delete
// of the record each time. Records count as entries for MemoryCache's and DiskCache's bounds and Len: a cached URL
// takes at least two.
//
// A response that varies (Vary) is stored as a variant, under a Vary marker that names the fields it varies on.
// Deleting the marker (an invalidation, a purge) makes every variant stored under it unreachable, for good: each
// marker has a random Generation, which its variants carry. Two first fetches of different variants of one resource
// that overlap, both storing before either finds the other's marker, can leave the variant stored first unreachable
// until it is fetched again; so does a marker that expires or is evicted before its variants. Variants stored by
// releases of this package before Generation are each fetched once more.
//
// A response the cache drains and discards (a 5xx it answers with a stale entry, say) is drained for at most 2s, or
// until the request's deadline if that is sooner, and then closed, so next's bodies must allow Close during Read, as
// net/http's do.
//
// A request with Cache-Control: only-if-cached (RFC 9111 §5.2.1.7) never reaches next: it is answered with a stored
// entry that needs no request to the origin (a fresh one, even without WithFreshness, or a stale one that the request's
// max-stale, stale-while-revalidate, with no refresh, or stale-if-error allows), or else with a 504 Gateway Timeout the
// cache builds. Without WithFreshness, an entry exists only if its response had a validator: one with only max-age was
// never stored, so only-if-cached gets the 504 for it. A request the cache can't answer at all, such as a POST, a GET
// with a body, one with its own conditional (If-None-Match, say) or with no-store, gets the 504 without being sent.
// With ContextWithoutCache, it goes to next untouched, unless Client.Do already let it skip the circuit breaker and the
// rate limiter as only-if-cached (see WithETagCache): then it gets the 504 too, and so does any later request of that
// attempt, with the header or not.
//
// The responses the cache builds (a fresh, revalidated or stale entry, or a HEAD answered from one) carry X-Cache: HIT
// or STALE, and the cache records each one, so that FromCache and IsStale report on them alone: a response the network
// answered has its X-Cache removed and is never FromCache, whatever an upstream cache said, and the 504 above is not
// FromCache either. The record follows the *[http.Response], not its headers, so a middleware above the cache that builds
// a new response in its place loses it.
func NewCacheTransport(next http.RoundTripper, cache Cache, opts ...CacheOption) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}

	if cache == nil {
		return next
	}
	// The cache and the coalescer read the response of every call beneath them, so a transport that breaks the
	// RoundTripper contract with neither a response nor an error fails the call there, as net/http fails it above.
	next = responseOrError{next}

	t := &cacheTransport{
		next:         next,
		direct:       next,
		cache:        cache,
		keyFunc:      DefaultCacheKey,
		maxBodySize:  defaultMaxBodySize,
		timeout:      defaultCacheBackendTimeout,
		logger:       discardLogger,
		now:          time.Now,
		revalidating: make(map[string]bool),
		deleting:     make(chan struct{}, maxBackgroundCacheDeletes),
		stripeSeed:   maphash.MakeSeed(),
	}
	for _, opt := range opts {
		opt(t)
	}

	if t.coalesce {
		limit := t.maxBodySize
		if limit <= 0 {
			limit = defaultMaxBodySize
		}

		c := newCoalescer(t.next, limit)
		c.keyFunc = t.keyFunc

		t.next = c
	}

	return t
}

// responseOrError is the transport beneath a cache transport, made to return a response or an error: a nil response
// with a nil error becomes ErrNilResponse.
type responseOrError struct {
	next http.RoundTripper
}

func (r responseOrError) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.next.RoundTrip(req)
	if resp == nil && err == nil {
		return nil, fmt.Errorf("%w (%T)", ErrNilResponse, r.next)
	}

	return resp, err
}

// CloseIdleConnections passes the call on to the transport beneath.
func (r responseOrError) CloseIdleConnections() {
	if ci, ok := r.next.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

// CloseIdleConnections passes the call on to the transport beneath the cache.
func (t *cacheTransport) CloseIdleConnections() {
	if ci, ok := t.direct.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

func (t *cacheTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.roundTrip(req, true)
}

//nolint:gocyclo
func (t *cacheTransport) roundTrip(req *http.Request, allowStale bool) (*http.Response, error) {
	// rep, if the retry loop asked for one, learns whether this hop used the network, so the circuit breaker is told
	// about the server, not the cache.
	rep := attemptReportFrom(req.Context())
	// cacheOnly is set when Do asked neither the circuit breaker nor the rate limiter about the attempt, because it had
	// only-if-cached: whatever was done to the request since, it is answered as only-if-cached, and fails closed with
	// the 504 wherever it would otherwise be sent on.
	cacheOnly := rep.onlyFromCache(t)
	if t.bypass.Load() || bypassingCache(req.Context()) {
		if cacheOnly {
			closeBody(req)
			rep.servedGatewayTimeout()

			return gatewayTimeoutResponse(req), nil
		}

		rep.sent()

		return fromNetwork(t.direct.RoundTrip(req))
	}

	reqCC := requestCacheControl(req.Header)

	onlyIfCached := cacheOnly || reqCC.has("only-if-cached")
	if !cacheable(req, reqCC) {
		if onlyIfCached {
			closeBody(req)
			rep.servedGatewayTimeout()

			return gatewayTimeoutResponse(req), nil
		}

		rep.sent()

		resp, err := t.next.RoundTrip(req)
		if err == nil && invalidates(req.Method, resp.StatusCode) {
			t.invalidate(req, resp)
		}

		return fromNetwork(resp, err)
	}

	ctx := req.Context()
	// A HEAD is answered from, and freshens, the stored GET response (RFC 9111 §4.3.5), and is never stored itself.
	head := req.Method == http.MethodHead
	key := t.cacheKey(req)
	entry, entryKey, known, gen := t.lookup(ctx, key, req)
	// stored is the entry a new response replaces, freshens or removes; entry, the one that may answer the request.
	stored := entry
	// blind is set when the lookup was skipped (cool-off) or failed: an entry may be stored under entryKey all the same,
	// so the deletes that keep a stored entry from being served again are made without having seen it. When the Vary
	// marker couldn't be read, entryKey is the marker's: deleting it makes the variants unreachable, which costs their
	// refetch, not more.
	// Such a delete runs in the background (see deleteInBackground): the backend that just failed the lookup must not
	// hold up the response.
	blind := !known
	// reloadBlind is set when a reload couldn't see the entry it must drop: the delete waits for the response, which,
	// if storable, replaces the entry instead (a background delete could land after that store and remove it).
	reloadBlind := false

	if reloading(ctx) {
		// Do rejected a 2xx on an earlier attempt, which this entry served, or stored as the body was read: drop it, so
		// it outlives neither this attempt nor a failed retry sequence.
		if stored != nil {
			t.delete(ctx, entryKey, req)
		} else if blind {
			reloadBlind = true
		}

		stored, blind = nil, false
		entry = nil
	}

	entry, rng := servableRange(req, entry)

	now := t.now()
	// servesFresh is set when an entry may answer without the network as fresh, or stale by max-stale or
	// stale-while-revalidate: with WithFreshness, unless Do is retrying after a rejected response (see
	// withCacheValidation), or with only-if-cached.
	servesFresh := t.freshness && !validationRequired(ctx) || onlyIfCached
	// only-if-cached (RFC 9111 §5.2.1.7) asks for a stored response that needs no request to the origin: a fresh one,
	// even without WithFreshness, or a stale one that max-stale, stale-while-revalidate (without the refresh) or
	// stale-if-error allows; failing that, a 504 that no server saw.
	if entry != nil && servesFresh {
		f := evaluate(entry, reqCC, now, t.heuristic)
		if f.fresh {
			rep.servedOffline()
			return t.buildResponse(req, entry, rng, CacheStatusHit, f.age, nil), nil
		}
		// A background refresh (allowStale false) carries the caller's max-stale, but must reach the origin.
		if allowStale && f.maxStale {
			rep.servedOffline()
			return t.buildResponse(req, entry, rng, CacheStatusStale, f.age, nil), nil
		}

		if allowStale && t.swrAllowed(f, reqCC) {
			if !onlyIfCached && t.revalidateInBackground(req, key) {
				rep.refreshStarted()
			}

			rep.servedOffline()

			return t.buildResponse(req, entry, rng, CacheStatusStale, f.age, nil), nil
		}
	}

	if onlyIfCached {
		if entry != nil {
			if f := evaluate(entry, reqCC, now, t.heuristic); t.staleAllowed(f, reqCC) {
				rep.servedOffline()
				return t.buildResponse(req, entry, rng, CacheStatusStale, f.age, nil), nil
			}
		}

		if reloadBlind {
			t.deleteInBackground(ctx, entryKey, req)
		}

		rep.servedGatewayTimeout()

		return gatewayTimeoutResponse(req), nil
	}

	if !head {
		// The response can be stored only under a generation record that was there before the request was sent.
		gen = t.ensureURLGeneration(ctx, req, gen)
	}

	// Revalidate or fetch. For a range request the validator must be a strong ETag: anything weaker doesn't promise
	// byte-identical content.
	validating := entry != nil && (entry.ETag != "" || entry.LastModified != "") &&
		(rng == nil || (entry.ETag != "" && !strings.HasPrefix(entry.ETag, "W/")))
	// A HEAD for a stored GET that Go's transport decoded asks for gzip, as the GET did (the transport adds it to GETs
	// alone), so that the HEAD's ETag describes the stored representation (see freshenFromHead).
	gzipHead := head && stored != nil && stored.Uncompressed && len(req.Header.Values(HeaderAcceptEncoding)) == 0

	outReq := req
	if validating || gzipHead {
		outReq = req.Clone(ctx)
	}

	if validating {
		if entry.ETag != "" {
			outReq.Header.Set(HeaderIfNoneMatch, entry.ETag)
		}

		if entry.LastModified != "" {
			outReq.Header.Set(HeaderIfModifiedSince, entry.LastModified)
		}
	}

	if gzipHead {
		outReq.Header.Set(HeaderAcceptEncoding, encodingGzip)
	}

	if t.coalesce {
		outReq = outReq.WithContext(withCoalesceGeneration(outReq.Context(), gen.epoch, gen.value, now))
	}

	rep.sent()

	resp, err := t.next.RoundTrip(outReq)

	sentKey := key
	if head {
		sentKey = t.keyFunc(req)
	}

	changed := err == nil && t.changedBelow(ctx, sentKey, outReq, validating, gzipHead, resp.Request)
	// stores is set when the response replaces what is stored under key. A response to a Range request other than a
	// 200 may concern only the range, which is not part of the key, so it neither replaces nor removes the entry.
	stores := err == nil && !changed && !head && (resp.StatusCode == http.StatusOK || req.Header.Get(HeaderRange) == "") &&
		t.urlCurrent(req, gen) && t.storable(resp)
	if gen.created && !stores {
		// A record no entry will be stored under is only in the way of other URLs' entries. It is deleted before the
		// response is returned, so that a request sent after this one never finds it gone from under its own lookup.
		t.delete(context.WithoutCancel(ctx), urlGenerationKey(req), req)
	}

	if reloadBlind && !stores {
		t.deleteInBackground(ctx, entryKey, req) // nothing will replace the rejected entry.
	}

	if changed {
		if validating && resp.StatusCode == http.StatusNotModified {
			// The 304 validated an entry stored for what the cache saw, not for what was sent: ask again without the
			// entry's validators.
			drainBodyBounded(ctx, resp.Body)
			return fromNetwork(t.direct.RoundTrip(req))
		}

		if gzipHead {
			asDecoded(resp)
		}

		return fromNetwork(resp, nil) // never stored, and never replaced by a stale entry.
	}

	if allowStale && t.staleOnError(ctx, entry, reqCC, resp, err) {
		if resp != nil {
			drainBodyBounded(ctx, resp.Body)
		}

		rep.servedStale(resp, err)

		return t.buildResponse(req, entry, rng, CacheStatusStale, currentAge(entry, t.now()), nil), nil
	}

	if err != nil {
		return nil, err
	}

	resp, _ = fromNetwork(resp, nil)

	switch {
	case resp.StatusCode == http.StatusNotModified:
		if validating {
			// The breaker is told about the 304 only in place of a stored 5xx, which would otherwise count as a
			// failure the server didn't have; for any other entry it sees the response built from it, as it always
			// has, so a predicate that takes a non-2xx for a failure isn't handed a 304.
			var notModified *http.Response
			if entry.StatusCode >= http.StatusInternalServerError {
				notModified = resp
			}

			rep.validated(notModified)

			return t.refresh(ctx, req, key, entryKey, entry, resp, rng, now, gen), nil
		}
	case head:
		if resp.StatusCode == http.StatusOK && stored != nil {
			if updated := t.freshenFromHead(ctx, key, entryKey, req, stored, resp, now, gen); updated != nil {
				// Validated as a 304 would have: answered from the freshened entry, with the header fields of the
				// representation the caller gets from a GET (not of a gzip one the cache asked about, see gzipHead).
				drainBodyBounded(ctx, resp.Body)
				rep.validated(nil)

				return t.buildResponse(req, updated, nil, CacheStatusHit, currentAge(updated, updated.StoredAt), resp), nil
			}
		}
	case resp.StatusCode == http.StatusPartialContent:
		// We asked about our entry and the server sent content instead: stale.
		if validating {
			t.delete(ctx, entryKey, req)
		}
	case stores:
		// A body that turns out too large to store removes the entry it would have replaced, as an unstorable 200 does
		// below.
		var drop func(context.Context)

		switch {
		case stored != nil:
			drop = func(ctx context.Context) { t.delete(ctx, entryKey, req) }
		case blind:
			drop = func(ctx context.Context) { t.deleteInBackground(ctx, entryKey, req) }
		}

		t.teeIntoCache(ctx, key, req, resp, now, gen, drop)
	case resp.StatusCode == http.StatusOK:
		if stored != nil {
			t.delete(ctx, entryKey, req)
		} else if blind {
			// What the lookup couldn't see may be older than this response, which can't replace it.
			t.deleteInBackground(ctx, entryKey, req)
		}
	case removesEntry(resp.StatusCode) && req.Header.Get(HeaderRange) == "":
		if stored != nil {
			t.delete(ctx, entryKey, req)
		} else if blind {
			t.deleteInBackground(ctx, entryKey, req)
		}
	}

	if gzipHead {
		// The caller asked a plain HEAD: it gets the header fields a GET would have, decoded.
		asDecoded(resp)
	}

	return resp, nil
}

// removesEntry reports whether a final status other than 200, 206 and 304, in a response that can't be stored, still
// says the stored entry no longer stands, so that it must not be served again, not even stale: the resource is gone
// (404, 410), now refused (401, 403), or elsewhere (300, 301, 302, 303, 307, 308). Every other status keeps the entry,
// because it is about the request, the proxy, the connection or the server's state rather than the representation
// (400, 407, 408, 416, 421, 425, 429, 5xx, which stale-if-error handles), or its meaning is unknown. The caller also
// keeps the entry when the request carried Range, since the answer may concern only the range, and Range is not part
// of the key.
func removesEntry(code int) bool {
	switch code {
	case http.StatusNotFound, http.StatusGone, http.StatusUnauthorized, http.StatusForbidden,
		http.StatusMultipleChoices, http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	}

	return false
}

// cacheable reports whether the cache may answer req, whose Cache-Control is reqCC: a GET, or a HEAD, which is answered
// from the stored GET. A GET's content has no defined semantics (RFC 9110 §9.3.1), nor a HEAD's (§9.3.2), and the key
// doesn't cover it, so requests with a body never use the cache; nor do requests that carry their own conditionals or
// no-store.
func cacheable(req *http.Request, reqCC cacheControl) bool {
	hasBody := req.Body != nil && req.Body != http.NoBody

	return (req.Method == http.MethodGet || req.Method == http.MethodHead) && !hasBody &&
		!hasAny(req.Header, callerConditionals) && !reqCC.has("no-store")
}

// cacheKey returns the key req's entry is stored under: a HEAD's is that of the same request as a GET, since it is
// answered from the stored GET response (RFC 9111 §4.3.5).
func (t *cacheTransport) cacheKey(req *http.Request) string {
	if req.Method != http.MethodHead {
		return t.keyFunc(req)
	}

	get := *req
	get.Method = http.MethodGet

	return t.keyFunc(&get)
}

// servableRange returns entry, and the byte range of it that req asks for, if any. A Range request can be answered
// from a complete stored 200, but only for a single satisfiable byte range: for any other, entry is nil. A HEAD's
// Range is ignored, as range handling is defined for GET alone (RFC 9110 §14.2).
func servableRange(req *http.Request, entry *CachedResponse) (*CachedResponse, *byteRange) {
	rangeHeader := req.Header.Get(HeaderRange)
	if rangeHeader == "" || entry == nil || req.Method == http.MethodHead {
		return entry, nil
	}

	if entry.StatusCode != http.StatusOK {
		return nil, nil
	}

	r, ok := parseByteRange(rangeHeader, int64(len(entry.Body)))
	if !ok {
		return nil, nil
	}

	return entry, &r
}

// answersOffline reports whether t answers req without the network: req has Cache-Control: only-if-cached, and
// doesn't skip the cache (ContextWithoutCache, or the cache turned off; see changedBelow).
func (t *cacheTransport) answersOffline(req *http.Request) bool {
	return !t.bypass.Load() && !bypassingCache(req.Context()) && requestCacheControl(req.Header).has("only-if-cached")
}

// answerOffline answers req, an attempt the circuit breaker or the rate limiter refused, from a stored entry alone, as
// roundTrip would without the network: a fresh entry (WithFreshness) as HIT, or a stale one that the request's
// max-stale (WithFreshness) or stale-if-error allows as STALE. A request with only-if-cached is answered as roundTrip
// answers it: a fresh entry even without WithFreshness, a stale one that stale-while-revalidate allows too, and
// otherwise the 504 (see gatewayTimeoutResponse). It never calls the transport beneath, so it starts no revalidation
// and no stale-while-revalidate refresh, and changes no entry; it fails with errNoOfflineAnswer when it has nothing to
// serve. rep, if not nil, records the answer.
//
//nolint:gocyclo
func (t *cacheTransport) answerOffline(req *http.Request, rep *attemptReport) (*http.Response, error) {
	if done, ok := req.Context().Value(cachePurgeKey{}).(chan error); ok {
		closeBody(req)

		select {
		case done <- t.purgeWithoutContent(req.Context(), req, false):
		default: // a middleware sent it twice; the first purge's result stands.
		}

		return nil, errPurged
	}

	reqCC := requestCacheControl(req.Header)
	if t.bypass.Load() || bypassingCache(req.Context()) {
		closeBody(req)
		return nil, errNoOfflineAnswer
	}

	onlyIfCached := reqCC.has("only-if-cached")

	var entry *CachedResponse
	if cacheable(req, reqCC) && !reloading(req.Context()) {
		entry, _, _, _ = t.lookup(req.Context(), t.cacheKey(req), req)
	} else {
		closeBody(req)
	}

	entry, rng := servableRange(req, entry)
	if entry != nil {
		f := evaluate(entry, reqCC, t.now(), t.heuristic)
		servesFresh := t.freshness && !validationRequired(req.Context()) || onlyIfCached
		status := ""

		switch {
		case f.fresh && servesFresh:
			status = CacheStatusHit
		case f.maxStale && servesFresh, onlyIfCached && t.swrAllowed(f, reqCC), t.staleAllowed(f, reqCC):
			status = CacheStatusStale
		}

		if status != "" {
			rep.servedOffline()
			return t.buildResponse(req, entry, rng, status, f.age, nil), nil
		}
	}

	if onlyIfCached {
		rep.servedGatewayTimeout()
		return gatewayTimeoutResponse(req), nil
	}

	return nil, errNoOfflineAnswer
}

// fromNetwork removes the cache status an upstream cache may have set on a response that the network answered, so that
// a caller that reads X-Cache below a cache transport sees this cache's status alone. FromCache and IsStale never read
// the header (see markCacheServed); without a cache transport nothing removes it.
func fromNetwork(resp *http.Response, err error) (*http.Response, error) {
	if resp != nil {
		resp.Header.Del(HeaderXCache)
	}

	return resp, err
}

type cacheValidateKey struct{}

// withCacheValidation marks a request that a fresh entry must not answer without the origin's say, as if it had
// Cache-Control: no-cache, except that stale-if-error still applies: Do sets it on the attempts after one whose
// response it rejected, which may be stored. Unlike withCacheReload, it keeps the entry, and the cache sends its
// validators.
func withCacheValidation(ctx context.Context) context.Context {
	return context.WithValue(ctx, cacheValidateKey{}, true)
}

func validationRequired(ctx context.Context) bool {
	b, _ := ctx.Value(cacheValidateKey{}).(bool)
	return b
}

type cacheReloadKey struct{}

// withCacheReload marks a request whose answer must come from the origin: Do sets it on the attempts after one whose
// 2xx it rejected, which the cache may have served, or stored and would validate again. The cache removes the entry
// it finds for such a request before asking the origin.
func withCacheReload(ctx context.Context) context.Context {
	return context.WithValue(ctx, cacheReloadKey{}, true)
}

func reloading(ctx context.Context) bool {
	b, _ := ctx.Value(cacheReloadKey{}).(bool)
	return b
}

// changedBelow reports whether sent, the request the transport beneath reports sending for outReq, has another key than
// key, once the header fields the cache itself added are taken out: its validators, when validating, and the
// Accept-Encoding of a HEAD for a decoded entry, when gzipHead (see roundTrip).
func (t *cacheTransport) changedBelow(ctx context.Context, key string, outReq *http.Request, validating, gzipHead bool, sent *http.Request) bool {
	if sent == nil || sent == outReq {
		return false
	}

	if validating || gzipHead {
		// Key what was sent without the header fields the cache itself added.
		r := *sent
		r.Header = sent.Header.Clone()

		if validating {
			for _, name := range callerConditionals {
				r.Header.Del(name)
			}
		}

		if gzipHead {
			r.Header.Del(HeaderAcceptEncoding)
		}

		sent = &r
	}

	if t.keyFunc(sent) == key {
		return false
	}

	if t.bypass.CompareAndSwap(false, true) {
		t.logger.WarnContext(ctx, "cache disabled: the transport beneath it changes the request's headers or Host, which the cache can't key; add such headers with Middleware, or key on less with WithCacheKeyFunc",
			"url", outReq.URL.Redacted())
	}

	return true
}

// backendContext bounds one call to the cache backend to the backend timeout. A Get, which the request waits for, also
// gets at most half of what remains of the request's deadline or its attempt's AttemptTimeout, so that a slow backend
// leaves the request time to go to the network. Either bound is the call's budget: running past it ends bctx with the
// cause errCacheBackendTimeout, which checkTimeout counts.
func (t *cacheTransport) backendContext(ctx context.Context, get bool) (context.Context, context.CancelFunc) {
	if get {
		if deadline, ok := requestDeadline(ctx); ok {
			if budget := time.Until(deadline) / 2; t.timeout <= 0 || budget < t.timeout {
				if budget <= 0 {
					return context.WithTimeout(ctx, 0) // the request's time is up, which is not the backend's doing.
				}

				return context.WithTimeoutCause(ctx, budget, errCacheBackendTimeout)
			}
		}
	}

	if t.timeout <= 0 {
		return ctx, func() {}
	}

	return context.WithTimeoutCause(ctx, t.timeout, errCacheBackendTimeout)
}

// backendDown reports whether the backend is being skipped, after a cool-off started less than cacheBackendCoolOff ago.
func (t *cacheTransport) backendDown(ctx context.Context) bool {
	until := t.downUntil.Load()
	if until == 0 {
		return false
	}

	if t.now().UnixNano() < until {
		return true
	}

	if t.downUntil.CompareAndSwap(until, 0) {
		t.logger.InfoContext(ctx, "cache backend cool-off over; using it again")
	}

	return false
}

// checkTimeout counts the backend call made under bctx, which has just returned (bctx is not yet cancelled). A call
// that ran past its budget (see backendContext), even one whose backend ignored bctx and returned late without an
// error, adds one to the count of consecutive overruns, and the cacheBackendCoolOffAfter-th starts a cool-off; a call
// that finished within its budget resets the count. A call ended by the request's own context says nothing about the
// backend and changes neither.
func (t *cacheTransport) checkTimeout(ctx, bctx context.Context) {
	t.countOverrun(ctx, bctx, &t.overruns)
}

// countOverrun counts the backend call made under bctx in overruns, a count of consecutive calls that ran past their
// budget, as checkTimeout describes, starting a cool-off at the cacheBackendCoolOffAfter-th.
func (t *cacheTransport) countOverrun(ctx, bctx context.Context, overruns *atomic.Int32) {
	if bctx.Err() == nil {
		overruns.Store(0)
		return
	}

	if context.Cause(bctx) != errCacheBackendTimeout || overruns.Add(1) < cacheBackendCoolOffAfter {
		return
	}

	overruns.Store(0)

	if t.downUntil.Swap(t.now().Add(cacheBackendCoolOff).UnixNano()) == 0 {
		t.logger.WarnContext(ctx, "cache backend ran past its timeout repeatedly; skipping it",
			"calls", cacheBackendCoolOffAfter, "timeout", t.timeout, "for", cacheBackendCoolOff)
	}
}

func (t *cacheTransport) get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if t.backendDown(ctx) {
		return nil, false, errCacheBackendSkipped
	}

	bctx, cancel := t.backendContext(ctx, true)
	defer cancel()
	defer t.checkTimeout(ctx, bctx)

	return t.cache.Get(bctx, key)
}

type attemptDeadlineKey struct{}

// withAttemptDeadline records when the attempt ctx belongs to times out under Client.AttemptTimeout, which ends it
// with a timer, not a context deadline; the zero time means none.
func withAttemptDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, attemptDeadlineKey{}, deadline)
}

// requestDeadline returns the earlier of ctx's deadline and its attempt's (see withAttemptDeadline).
func requestDeadline(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if ad, _ := ctx.Value(attemptDeadlineKey{}).(time.Time); !ad.IsZero() && (!ok || ad.Before(deadline)) {
		deadline, ok = ad, true
	}

	return deadline, ok
}

// lookup returns the entry that may answer req, if any, and the key it is (or would be) stored under. known is false
// when a Get was skipped or failed, so that an entry may be stored under that key unseen. gen is what it read of the
// generation record of req's URL, which a response stored for req must still find (see store).
//
// A variant is returned only if it has its marker's Generation: deleting a marker (an invalidation, a purge) leaves
// its variants in the backend, and a marker stored afresh later, for the same fields, has a new Generation, so it
// never makes them reachable again. Entries without one, from earlier releases, never match.
//
// Likewise, an entry is returned only if the generation record of req's URL is there and its URLGeneration is the
// record's Generation: an invalidation or a purge deletes the record, and a record created afresh has a new random
// Generation, so every entry stored for the URL before is unreachable for good, whatever request headers it was stored
// under; so is every entry once its record is evicted or expires. An entry without a URLGeneration, from an earlier
// release, never matches. When the record can't be read, or an invalidation of the URL by this transport is pending
// (see invalidateURL), nothing is returned, and known is false.
//
// The entry and the record are read at once, so that a hit costs the time of one backend round trip, not two.
func (t *cacheTransport) lookup(ctx context.Context, key string, req *http.Request) (
	entry *CachedResponse, entryKey string, known bool, gen urlGen,
) {
	stripe := t.urlStripe(req)
	// Taken before the record is read, so that an invalidation from here on is seen by the store (see store).
	epoch := t.epochs[stripe].Load()
	stores := t.stores[stripe].Load()
	// An invalidation's record delete pending before the reads may finish during them, after the record was read:
	// pending is checked on both sides of them.
	pendingBefore := t.pending[stripe].Load() > 0

	// The record is read in a goroutine of its own, where no caller could recover a panic in the backend: it is handed
	// to the caller, which panics again with it.
	type record struct {
		gen      urlGen
		panicked *panicError
	}

	recorded := make(chan record, 1)

	go func() {
		var r record

		defer func() {
			if v := recover(); v != nil {
				r.panicked = recovered(v, "cache lookup")
			}

			recorded <- r
		}()

		r.gen = t.urlGeneration(ctx, req)
	}()

	entry, entryKey, known = t.lookupEntry(ctx, key, req)

	r := <-recorded
	if r.panicked != nil {
		panic(r.panicked)
	}

	gen = r.gen

	gen.epoch, gen.stores = epoch, stores
	if pendingBefore || t.pending[stripe].Load() > 0 {
		gen.read = false
	}

	if !known || !gen.read {
		return nil, entryKey, false, urlGen{epoch: epoch}
	}

	if entry != nil && (gen.value == "" || entry.URLGeneration != gen.value) {
		entry = nil
	}

	return entry, entryKey, true, gen
}

// lookupEntry returns the entry stored for req under key, or the variant of it req selects, as lookup does, without
// looking at the URL's generation.
func (t *cacheTransport) lookupEntry(ctx context.Context, key string, req *http.Request) (
	entry *CachedResponse, entryKey string, known bool,
) {
	entry, ok, err := t.get(ctx, key)
	if err != nil {
		t.getFailed(ctx, req, err)
		return nil, key, false
	}

	if !ok || entry == nil {
		return nil, key, true
	}

	if len(entry.VaryFields) == 0 {
		if entry.StatusCode == 0 {
			return nil, key, true // a marker whose VaryFields a backend lost: never serve it.
		}

		return entry, key, true
	}

	marker := entry
	vkey := variantKey(key, marker.VaryFields, req.Header)

	variant, ok, err := t.get(ctx, vkey)
	if err != nil {
		t.getFailed(ctx, req, err)
		return nil, vkey, false
	}

	if !ok || variant == nil || len(variant.VaryFields) > 0 || variant.StatusCode == 0 ||
		marker.Generation == "" || variant.Generation != marker.Generation {
		return nil, vkey, true
	}

	return variant, vkey, true
}

// urlGen is what was read of the generation record of a URL (see urlGenerationKey).
type urlGen struct {
	// value is the record's Generation, or "" when the URL has no record.
	value string

	// read is false when the record couldn't be read (the Get was skipped or failed), or has no Generation (its backend
	// dropped it): no entry for the URL may then be served or stored.
	read bool

	// epoch is the URL's invalidation epoch in this transport (see invalidateURL) before the record was read.
	epoch uint64

	// stores is the URL's stripe's count of responses stored by this transport before the record was read.
	stores uint64

	// created is set when this request created the record (see ensureURLGeneration).
	created bool
}

// urlGeneration reads the generation record of req's URL.
func (t *cacheTransport) urlGeneration(ctx context.Context, req *http.Request) urlGen {
	rec, ok, err := t.get(ctx, urlGenerationKey(req))
	switch {
	case err != nil:
		t.getFailed(ctx, req, err)
		return urlGen{}
	case !ok || rec == nil:
		return urlGen{read: true}
	case rec.Generation == "":
		return urlGen{}
	}

	return urlGen{value: rec.Generation, read: true}
}

// urlStripe returns the index, in epochs and pending, of req's URL. URLs share an index when their hashes collide,
// which costs a store that need not have been skipped, never one that should have been.
func (t *cacheTransport) urlStripe(req *http.Request) int {
	return int(maphash.String(t.stripeSeed, urlGenerationKey(req)) % urlStripes)
}

// ensureURLGeneration makes sure that req's URL, which gen says had no generation record when it was looked up, has one
// before req, a GET, is sent, so that its response can be stored under it (see store): it creates one with a new random
// Generation, with the backend's Add if it is a CacheAdder, so that a record another process has just created is never
// replaced, or else with a Set. When Add finds a key that then reads as a miss (a record in another release's format,
// or one deleted again since), the record is replaced with Set, lest the URL never be cached. Without Add, two
// processes creating the record for one URL at once may each store an entry under its own: the one whose record was
// replaced is a miss, not a stale hit, since Generations are random and never reused. If the record can't be read or
// created, the returned urlGen isn't read, and nothing will be stored.
func (t *cacheTransport) ensureURLGeneration(ctx context.Context, req *http.Request, gen urlGen) urlGen {
	if !gen.read || gen.value != "" {
		return gen
	}

	failed := urlGen{epoch: gen.epoch, stores: gen.stores}
	if t.backendDown(ctx) {
		return failed
	}

	key := urlGenerationKey(req)
	// StatusCode 0: never served, even if a key function gave an entry the same key.
	rec := &CachedResponse{Generation: newGeneration(), StoredAt: t.now()}

	added, err := t.add(ctx, key, rec)
	switch {
	case err != nil:
		t.logger.WarnContext(ctx, "etag cache set failed", "url", req.URL.Redacted(), "error", err)
		return failed
	case added:
		return urlGen{value: rec.Generation, read: true, epoch: gen.epoch, stores: gen.stores, created: true}
	}

	cur := t.urlGeneration(ctx, req) // another request created it since the lookup.
	if cur.read && cur.value == "" {
		// The backend holds something under key that it reads as a miss (a record in another release's format, say), or
		// the record was deleted again since: either way, a new one replaces it, as it would without Add, lest the URL
		// never be cached.
		if err := t.replace(ctx, key, rec); err != nil {
			t.logger.WarnContext(ctx, "etag cache set failed", "url", req.URL.Redacted(), "error", err)
			return failed
		}

		return urlGen{value: rec.Generation, read: true, epoch: gen.epoch, stores: gen.stores, created: true}
	}

	if !cur.read {
		return failed
	}

	cur.epoch, cur.stores = gen.epoch, gen.stores

	return cur
}

// add stores entry under key if key holds nothing, as CacheAdder.Add does, and reports whether it did. Without a
// CacheAdder, or one that can't (errors.ErrUnsupported), it stores entry with Set, and reports that it did.
func (t *cacheTransport) add(ctx context.Context, key string, entry *CachedResponse) (bool, error) {
	bctx, cancel := t.backendContext(ctx, false)
	defer cancel()
	defer t.checkTimeout(ctx, bctx)

	if a, ok := t.cache.(CacheAdder); ok {
		added, err := a.Add(bctx, key, entry)
		if !errors.Is(err, errors.ErrUnsupported) {
			return added, err
		}
	}

	return true, t.cache.Set(bctx, key, entry)
}

// replace stores entry under key with Set, bounded as add is.
func (t *cacheTransport) replace(ctx context.Context, key string, entry *CachedResponse) error {
	bctx, cancel := t.backendContext(ctx, false)
	defer cancel()
	defer t.checkTimeout(ctx, bctx)

	return t.cache.Set(bctx, key, entry)
}

// invalidateURL deletes the generation record of req's URL, so that no entry stored for the URL before, under any key,
// is served again (see lookup), and no response to a request looked up before is stored (see store): the record a
// later request creates has a new Generation. Before that, it advances the URL's invalidation epoch in this transport,
// so that a response of this process in flight across the invalidation is never stored, whatever becomes of the
// record (a failed delete, a record created again meanwhile). Like a delete, it is tried during a cool-off, bounded by
// the backend timeout; then, with background set, it runs in the background (see deleteInBackground), and until it is
// done nothing for the URL is served or stored by this transport, even if the cool-off ends first. If it fails, the
// entries stored under the record stay servable: the error is logged, or returned to PurgeCache.
func (t *cacheTransport) invalidateURL(ctx context.Context, req *http.Request, background bool) error {
	stripe := t.urlStripe(req)
	t.epochs[stripe].Add(1)

	key := urlGenerationKey(req)

	if background && t.backendDown(ctx) {
		t.pending[stripe].Add(1)

		if !t.inBackground(ctx, req, func(ctx context.Context) {
			defer t.pending[stripe].Add(-1)

			t.delete(ctx, key, req)
		}) {
			defer t.pending[stripe].Add(-1)
			return t.deleteKey(ctx, key) // never dropped: there is no slot, so wait for it.
		}

		return nil
	}

	return t.deleteKey(ctx, key)
}

func (t *cacheTransport) getFailed(ctx context.Context, req *http.Request, err error) {
	if err != errCacheBackendSkipped {
		t.logger.WarnContext(ctx, "etag cache get failed", "url", req.URL.Redacted(), "error", err)
	}
}

func window(directive time.Duration, has bool, fallback time.Duration) time.Duration {
	if has {
		return directive
	}

	return fallback
}

func (t *cacheTransport) staleOnError(ctx context.Context, entry *CachedResponse, reqCC cacheControl, resp *http.Response, err error) bool {
	if entry == nil {
		return false
	}

	if err != nil {
		// The caller giving up is not a server failure, but an attempt that hit Client.AttemptTimeout is: the server
		// was too slow.
		if ctx.Err() != nil && !errors.Is(context.Cause(ctx), ErrAttemptTimeout) {
			return false
		}
	} else {
		switch resp.StatusCode {
		case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		default:
			return false
		}
	}

	return t.staleAllowed(evaluate(entry, reqCC, t.now(), t.heuristic), reqCC)
}

// swrAllowed reports whether stale-while-revalidate lets an entry evaluated as f be served while it is refreshed. The
// option's default window applies to a stored 200 alone: an entry of any other status is served stale only within its
// response's own stale-while-revalidate.
func (t *cacheTransport) swrAllowed(f freshness, reqCC cacheControl) bool {
	return t.swrEnabled && !f.mustRevalidate && !reqCC.has("no-cache") && !reqCC.has("max-age") &&
		!reqCC.has("min-fresh") && (f.hasSWR || f.status == http.StatusOK) &&
		f.staleness <= window(f.swr, f.hasSWR, t.swrDefault)
}

// staleAllowed reports whether stale-if-error lets an entry evaluated as f be served in place of a failure. As with
// swrAllowed, the option's default window applies to a stored 200 alone.
func (t *cacheTransport) staleAllowed(f freshness, reqCC cacheControl) bool {
	if !t.sieEnabled || reqCC.has("no-cache") {
		return false // no-cache: never serve without successful validation
	}

	return !f.mustRevalidate && (f.hasSIE || f.status == http.StatusOK) &&
		f.staleness <= window(f.sie, f.hasSIE, t.sieDefault)
}

func (t *cacheTransport) revalidateInBackground(req *http.Request, key string) bool {
	t.mu.Lock()
	if t.revalidating[key] {
		t.mu.Unlock()
		return false
	}

	t.revalidating[key] = true
	t.mu.Unlock()

	// The refresh outlives the attempt, so it must not write into the attempt's report, nor have its Gets bounded by
	// the attempt's deadline.
	ctx, cancel := context.WithTimeout(withAttemptDeadline(withAttemptReport(context.WithoutCancel(req.Context()), nil), time.Time{}), backgroundRevalidateTimeout)
	bg := req.Clone(ctx)
	bg.Header.Del(HeaderRange)
	bg.Method = http.MethodGet // a HEAD's entry is the GET's.

	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		defer cancel()
		defer func() {
			t.mu.Lock()
			delete(t.revalidating, key)
			t.mu.Unlock()
		}()
		defer t.logPanic(ctx, "background revalidation", bg)

		resp, err := t.roundTrip(bg, false)
		if err != nil {
			t.logger.WarnContext(ctx, "cache background revalidation failed", "url", bg.URL.Redacted(), "error", err)
			return
		}

		_, _ = io.Copy(io.Discard, resp.Body) // reading to EOF lets a new response be stored.
		resp.Body.Close()
	}()

	return true
}

// logPanic, deferred in a goroutine of the cache transport that no caller waits for (a background revalidation or
// write), recovers a panic in the transport beneath or the backend and logs it with its stack: unrecovered there, it
// would kill the process, and there is no caller to hand it to.
func (t *cacheTransport) logPanic(ctx context.Context, what string, req *http.Request) {
	if v := recover(); v != nil {
		t.logger.ErrorContext(ctx, "panic in cache "+what, "url", req.URL.Redacted(), "panic", v, "stack", string(debug.Stack()))
	}
}

func (t *cacheTransport) delete(ctx context.Context, key string, req *http.Request) {
	if err := t.deleteKey(ctx, key); err != nil {
		t.logger.WarnContext(ctx, "etag cache delete failed", "url", req.URL.Redacted(), "error", err)
	}
}

// deleteKey deletes key from the backend. Unlike Get and Set, Delete is tried during a cool-off, still bounded by the
// backend timeout: it is rare, and an entry left behind could be served once the cool-off ends.
func (t *cacheTransport) deleteKey(ctx context.Context, key string) error {
	bctx, cancel := t.backendContext(ctx, false)
	defer cancel()
	defer t.checkTimeout(ctx, bctx)

	return t.cache.Delete(bctx, key)
}

// purge deletes what req, a GET, would be answered from: its entry, or its Vary marker and the variant req selects.
// Other variants stay in the backend, unreachable (see lookup). When the Get of the marker is skipped (cool-off) or
// fails, only key is deleted, which is the marker if there is one; in a cool-off, with background set, that delete runs
// in the background (see deleteInBackground), as nothing reads the backend until the cool-off ends.
func (t *cacheTransport) purge(ctx context.Context, req *http.Request, background bool) error {
	key := t.keyFunc(req)
	if background && t.backendDown(ctx) {
		t.deleteInBackground(ctx, key, req)
		return nil
	}

	entry, ok, err := t.get(ctx, key)
	if err == nil && (!ok || entry == nil) {
		return nil
	}

	var errs []error
	if err != nil && err != errCacheBackendSkipped {
		errs = append(errs, err)
	}

	errs = append(errs, t.deleteKey(ctx, key))
	if err == nil && len(entry.VaryFields) > 0 {
		errs = append(errs, t.deleteKey(ctx, variantKey(key, entry.VaryFields, req.Header)))
	}

	return errors.Join(errs...)
}

// invalidates reports whether a response with status code to a request with method invalidates what is stored for
// its target (RFC 9111 §4.4): the method is unsafe and the status not an error (2xx or 3xx).
func invalidates(method string, code int) bool {
	switch method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return false
	}

	return code >= 200 && code < 400
}

// invalidate deletes what is stored for req's URL, and for the URLs in resp's Location and Content-Location when they
// have req's origin, after resp, a non-error response to an unsafe request: each as a GET with req's headers would find
// it (see invalidationRequest), and, when it is keyed differently, as one without the headers that describe req's
// content (Content-*, and requestContentHeaders) would: a GET sent by the same code may carry them all (a Content-Type
// every request of a Client carries) or none of them. It runs before the response is returned, so that a GET sent
// after it goes to the origin; a failure is logged, never returned.
func (t *cacheTransport) invalidate(req *http.Request, resp *http.Response) {
	// The response is in hand, so the request's cancellation must not stop the deletes, nor its attempt's deadline
	// bound their Gets: the backend timeout does.
	ctx := withAttemptDeadline(context.WithoutCancel(req.Context()), time.Time{})
	for _, u := range invalidationTargets(req.URL, resp) {
		if err := t.purgeWithoutContent(ctx, invalidationRequest(ctx, req, u), true); err != nil {
			t.logger.WarnContext(ctx, "etag cache invalidation failed", "url", u.Redacted(), "error", err)
		}
	}
}

// purgeWithoutContent makes every entry stored for get's URL unreachable (see invalidateURL), and purges (see purge)
// what get, a GET, would be answered from, and, when it is keyed differently, what get without the headers that
// describe a request's content would be (see withoutContentHeaders): the entries it can find by key are deleted too, so
// that they are gone even if the URL's generation record is lost.
func (t *cacheTransport) purgeWithoutContent(ctx context.Context, get *http.Request, background bool) error {
	errs := []error{t.invalidateURL(ctx, get, background), t.purge(ctx, get, background)}
	if bare := withoutContentHeaders(get); t.keyFunc(bare) != t.keyFunc(get) {
		errs = append(errs, t.purge(ctx, bare, background))
	}

	return errors.Join(errs...)
}

// invalidationTargets returns base and the URLs of resp's Location and Content-Location headers, resolved against base,
// that have base's origin, without fragments or repeats.
func invalidationTargets(base *url.URL, resp *http.Response) []*url.URL {
	targets := []*url.URL{base}

	for _, name := range []string{HeaderLocation, HeaderContentLocation} {
		v := resp.Header.Get(name)
		if v == "" {
			continue
		}

		u, err := base.Parse(v)
		if err != nil || !sameOrigin(base, u) {
			continue
		}

		if u.User == nil {
			u.User = base.User
		}

		u.Fragment, u.RawFragment = "", ""
		if !slices.ContainsFunc(targets, func(t *url.URL) bool { return t.String() == u.String() }) {
			targets = append(targets, u)
		}
	}

	return targets
}

// sameOrigin reports whether a and b have the same scheme, host and port, a port left out being the scheme's default.
func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Hostname(), b.Hostname()) &&
		effectivePort(a) == effectivePort(b)
}

// invalidationRequest returns the GET for u that a lookup would key: req's headers and Host, without req's content,
// so that it carries the same identity as a GET the caller sends.
func invalidationRequest(ctx context.Context, req *http.Request, u *url.URL) *http.Request {
	g := req.Clone(ctx)
	g.Method = http.MethodGet

	g.URL = u
	if u.Host != req.URL.Host {
		g.Host = ""
	}

	g.Body, g.GetBody, g.ContentLength, g.TransferEncoding, g.Trailer = nil, nil, 0, nil, nil

	return g
}

// withoutContentHeaders returns a copy of g without the headers that describe a request's content: Content-*, and
// requestContentHeaders.
func withoutContentHeaders(g *http.Request) *http.Request {
	bare := *g

	bare.Header = g.Header.Clone()
	for name := range bare.Header {
		c := http.CanonicalHeaderKey(name)
		if strings.HasPrefix(c, headerPrefixContent) || slices.Contains(requestContentHeaders, c) {
			delete(bare.Header, name)
		}
	}

	return &bare
}

// gatewayTimeoutResponse is the cache's answer to a request with Cache-Control: only-if-cached that it has no stored
// response for (RFC 9111 §5.2.1.7).
func gatewayTimeoutResponse(req *http.Request) *http.Response {
	code := http.StatusGatewayTimeout

	return &http.Response{
		Status:     fmt.Sprintf("%d %s", code, http.StatusText(code)),
		StatusCode: code,
		Proto:      protoHTTP11,
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     http.Header{HeaderContentLength: {"0"}},
		Body:       http.NoBody,
		Request:    req,
	}
}

// deleteInBackground deletes key without holding up the request: it is made when the lookup was skipped (cool-off) or
// failed, so the backend may well be slow or down. It runs under ctx's values but not its cancellation, bounded by the
// backend timeout, and at most maxBackgroundCacheDeletes run at once: past that, it is dropped (and logged, once until a
// slot frees), so an entry may then outlive what removed it until the origin is asked again.
func (t *cacheTransport) deleteInBackground(ctx context.Context, key string, req *http.Request) {
	t.inBackground(ctx, req, func(ctx context.Context) { t.delete(ctx, key, req) })
}

// inBackground runs op, a backend write for req, as deleteInBackground runs its delete, and reports whether it did:
// false means that there was no free slot, and that op was not run.
func (t *cacheTransport) inBackground(ctx context.Context, req *http.Request, op func(context.Context)) bool {
	select {
	case t.deleting <- struct{}{}:
	default:
		if t.dropping.CompareAndSwap(false, true) {
			t.logger.WarnContext(ctx, "etag cache delete dropped: too many background deletes in flight", "url", req.URL.Redacted())
		}

		return false
	}

	ctx = context.WithoutCancel(ctx)

	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		defer func() {
			<-t.deleting
			t.dropping.Store(false)
		}()
		defer t.logPanic(ctx, "background write", req)

		op(ctx)
	}()

	return true
}

func (t *cacheTransport) refresh(ctx context.Context, req *http.Request, key, entryKey string, entry *CachedResponse, notModified *http.Response, rng *byteRange, requestTime time.Time, gen urlGen) *http.Response {
	drainBodyBounded(ctx, notModified.Body)
	updated := t.freshened(entry, notModified, requestTime)
	resp := t.buildResponse(req, updated, rng, CacheStatusHit, currentAge(updated, updated.StoredAt), notModified)
	t.storeFreshened(ctx, key, entryKey, req, updated, gen)

	return resp
}

// storeFreshened stores updated, an entry freshened by a 304 or a HEAD's 200, under key, or, if its new header fields
// say it can't be stored (no-store, Vary: *), deletes the entry at entryKey instead. store, not set: a variant goes
// under its Vary marker, which store reads again, as it may have been deleted (or replaced) since the lookup, and the
// URL's generation record, which gen must still match.
func (t *cacheTransport) storeFreshened(ctx context.Context, key, entryKey string, req *http.Request, updated *CachedResponse, gen urlGen) {
	if parseCacheControl(updated.Header).has("no-store") || varyStar(updated.Header) {
		t.delete(ctx, entryKey, req)
		return
	}

	t.store(ctx, key, req, updated, gen)
}

// freshenFromHead updates stored, the GET response a HEAD's 200 could have been chosen for, as RFC 9111 §4.3.5 says:
// when stored is a 200, and the HEAD has an ETag, Last-Modified or Content-Length, and each of those it has matches
// stored's (ETags compared weakly, RFC 9110 §8.8.3.2), stored takes its header fields (see storeFreshened), but keeps
// its own ETag; it returns the updated entry, unless its new header fields made it unstorable (no-store, Vary: *) and
// it was deleted instead. A HEAD with none of them proves nothing, and leaves stored alone, as does any status but 200
// (the caller checks).
//
// The HEAD's ETag and length describe the stored representation when it has stored's content coding: gzip for an entry
// Go's transport decoded (Uncompressed), since the cache then asks for gzip as the GET did (see roundTrip), or stored's
// Content-Encoding, which the GET's caller asked for with Accept-Encoding, a header DefaultCacheKey keys, so that the
// HEAD, looked up under the GET's key, carries the same. Its length is not compared for a decoded entry, though: Go's
// transport drops the gzip representation's length from the GET it decodes, so there is nothing to compare it with.
// A HEAD in another coding than stored's (a server that ignores Accept-Encoding on HEADs, or a key function that
// doesn't key it) describes another representation, which servers give an ETag (nginx's W/"v1" and "v1", Apache's
// "v1-gzip" and "v1") and length of its own: when only those differ, stored is left alone.
//
// Any other mismatch marks stored stale (MarkedStale), unless it already is: it is validated before it is used again,
// and may still be served stale.
//
//nolint:gocyclo
func (t *cacheTransport) freshenFromHead(ctx context.Context, key, entryKey string, req *http.Request, stored *CachedResponse, head *http.Response, requestTime time.Time, gen urlGen) *CachedResponse {
	etag, lm, cl := head.Header.Get(HeaderETag), head.Header.Get(HeaderLastModified), head.Header.Get(HeaderContentLength)
	sameCoding := strings.EqualFold(strings.TrimSpace(head.Header.Get(HeaderContentEncoding)), storedCoding(stored))

	checkLength := cl != "" && (!stored.Uncompressed || !sameCoding)
	if etag == "" && lm == "" && !checkLength {
		return nil
	}

	lmMatches := lm == "" || lm == stored.LastModified
	etagMatches := etag == "" || weakETagMatch(etag, stored.ETag)

	lengthMatches := !checkLength || cl == strconv.Itoa(len(stored.Body))
	switch {
	case stored.StatusCode == http.StatusOK && lmMatches && etagMatches && lengthMatches:
		if etag != stored.ETag {
			// Only weakly equal: the stored one is what validates the stored bytes.
			h := *head
			h.Header = head.Header.Clone()
			h.Header.Del(HeaderETag)
			head = &h
		}

		updated := t.freshened(stored, head, requestTime)
		t.storeFreshened(ctx, key, entryKey, req, updated, gen)

		if parseCacheControl(updated.Header).has("no-store") || varyStar(updated.Header) {
			return nil // deleted, not freshened.
		}

		return updated
	case stored.StatusCode == http.StatusOK && lmMatches && !sameCoding, stored.MarkedStale:
	default:
		stale := stored.Clone()
		stale.MarkedStale = true
		t.store(ctx, key, req, stale, gen)
	}

	return nil
}

// storedCoding returns the content coding of the representation stored was taken from: gzip if Go's transport decoded
// it, its Content-Encoding otherwise ("" for none).
func storedCoding(stored *CachedResponse) string {
	if stored.Uncompressed {
		return encodingGzip
	}

	return strings.TrimSpace(stored.Header.Get(HeaderContentEncoding))
}

// asDecoded makes resp, the response to a HEAD the cache asked gzip for (see roundTrip), look as Go's transport makes a
// GET's that it asked gzip for once it decodes it: without Content-Encoding: gzip and the gzip representation's length,
// and Uncompressed. A response in another coding, which Go's transport would not have decoded, is left as it is.
func asDecoded(resp *http.Response) {
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get(HeaderContentEncoding)), encodingGzip) {
		return
	}

	resp.Header.Del(HeaderContentEncoding)
	resp.Header.Del(HeaderContentLength)
	resp.ContentLength = -1
	resp.Uncompressed = true
}

// weakETagMatch reports whether entity tags a and b match by the weak comparison (RFC 9110 §8.8.3.2): equal once any
// W/ prefix is dropped.
func weakETagMatch(a, b string) bool {
	return strings.TrimPrefix(a, "W/") == strings.TrimPrefix(b, "W/")
}

// freshened returns a copy of entry updated with the header fields of notModified, a 304 or a HEAD's 200 that
// validated it, which the request sent at requestTime got.
func (t *cacheTransport) freshened(entry *CachedResponse, notModified *http.Response, requestTime time.Time) *CachedResponse {
	updated := entry.Clone()
	updated.Header = cloneHeader(updated.Header)
	// RFC 9111 §3.2: the 304's (or HEAD's) fields replace the stored ones, except those that describe the stored body,
	// which it has none of, and those named in its Connection header. Content-Encoding is one of them: the stored bytes
	// are either decoded (Uncompressed) or exactly as the origin coded them then, so a 304's value would mislabel them.
	// stripUncacheable then drops hop-by-hop and per-exchange fields (Set-Cookie, quota), which entries may also hold
	// from before stripping or from custom backends.
	skip := map[string]bool{HeaderContentLength: true, HeaderContentRange: true, HeaderContentEncoding: true, HeaderXCache: true}

	for _, line := range notModified.Header.Values(HeaderConnection) {
		for _, name := range strings.Split(line, ",") {
			skip[http.CanonicalHeaderKey(strings.TrimSpace(name))] = true
		}
	}

	merged := make(http.Header)

	for name, vs := range notModified.Header {
		if name = http.CanonicalHeaderKey(name); len(vs) > 0 && !skip[name] {
			merged[name] = append(merged[name], vs...)
		}
	}

	for name, vs := range merged {
		updated.Header.Del(name)
		updated.Header[name] = vs
	}

	stripUncacheable(updated.Header)

	if notModified.Header.Get(HeaderAge) == "" {
		updated.Header.Del(HeaderAge)
	}

	now := t.now()
	if notModified.Header.Get(HeaderDate) == "" {
		// The stored response was just validated, so it is current as of now.
		updated.Header.Set(HeaderDate, now.UTC().Format(http.TimeFormat))
	}

	if etag := notModified.Header.Get(HeaderETag); etag != "" {
		updated.ETag = etag
	}

	if lm := notModified.Header.Get(HeaderLastModified); lm != "" {
		updated.LastModified = lm
	}

	updated.RequestTime, updated.StoredAt = requestTime, now
	updated.MarkedStale = false

	return updated
}

func (t *cacheTransport) buildResponse(req *http.Request, entry *CachedResponse, rng *byteRange, cacheStatus string, age time.Duration, notModified *http.Response) *http.Response {
	header := cloneHeader(entry.Header)
	stripUncacheable(header) // entries may come from custom backends.

	if notModified != nil {
		// Per-exchange fields (cookies, fresh quota) of the 304 belong to this response only: refresh never stores
		// them.
		for name, values := range notModified.Header {
			if isExchangeHeader(name) {
				key := http.CanonicalHeaderKey(name)
				header[key] = append(header[key], values...)
			}
		}
	}

	body, code := entry.Body, entry.StatusCode
	if rng != nil {
		body, code = entry.Body[rng.start:rng.end+1], http.StatusPartialContent
		header.Set(HeaderContentRange, fmt.Sprintf("bytes %d-%d/%d", rng.start, rng.end, len(entry.Body)))
	}

	if code == http.StatusNoContent {
		header.Del(HeaderContentLength) // RFC 9110 §8.6.
	} else {
		header.Set(HeaderContentLength, strconv.Itoa(len(body)))
	}

	header.Set(HeaderAge, strconv.FormatInt(int64(max(age, 0)/time.Second), 10))
	header.Set(HeaderXCache, cacheStatus)
	// A HEAD gets the stored GET's header fields, Content-Length included, without its content (RFC 9110 §9.3.2).
	var content = io.NopCloser(bytes.NewReader(body))
	if req.Method == http.MethodHead {
		content = http.NoBody
	}

	resp := &http.Response{
		Status:        fmt.Sprintf("%d %s", code, http.StatusText(code)),
		StatusCode:    code,
		Proto:         protoHTTP11,
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          content,
		ContentLength: int64(len(body)),
		Uncompressed:  entry.Uncompressed,
		Request:       req,
	}
	if notModified != nil {
		resp.Proto, resp.ProtoMajor, resp.ProtoMinor = notModified.Proto, notModified.ProtoMajor, notModified.ProtoMinor
		resp.TLS = notModified.TLS
	}

	markCacheServed(resp, cacheStatus)

	return resp
}

// storable reports whether resp may be stored (RFC 9111 §3) and is worth it: it needs a validator, or, with
// WithFreshness, an explicit lifetime, since without one nothing would be served from it unrevalidated.
func (t *cacheTransport) storable(resp *http.Response) bool {
	cc := parseCacheControl(resp.Header)
	if cc.has("no-store") || closeDelimited(resp) || varyStar(resp.Header) || !storableStatus(resp.StatusCode, resp.Header, cc) {
		return false
	}
	// A response that sets a cookie started or changed a session, so its body may belong to that session alone.
	if len(resp.Header.Values(HeaderSetCookie)) > 0 {
		return false
	}

	if t.maxBodySize > 0 && resp.ContentLength > t.maxBodySize {
		return false
	}

	if resp.Header.Get(HeaderETag) != "" || resp.Header.Get(HeaderLastModified) != "" {
		return true
	}

	return t.freshness && freshnessLifetime(&CachedResponse{Header: resp.Header, StoredAt: t.now()}) > 0
}

// storableStatus reports whether a response with status code, header h and Cache-Control cc may be stored, as far as
// its status goes (RFC 9111 §3): a final status other than 206 (partial content is never stored) and 304, which is
// heuristically cacheable (RFC 9110 §15.1) or comes with max-age, Expires or public. private, which would also allow
// it in a private cache, does not: some frameworks send it on every response, errors included. With must-understand,
// the status must also be one the cache knows.
func storableStatus(code int, h http.Header, cc cacheControl) bool {
	switch {
	case code < http.StatusOK, code == http.StatusPartialContent, code == http.StatusNotModified:
		return false
	case cc.has("must-understand") && http.StatusText(code) == "":
		return false
	}

	return heuristicallyCacheable(code) || cc.has("max-age") || cc.has("public") || len(h.Values(HeaderExpires)) > 0
}

func closeDelimited(resp *http.Response) bool {
	return resp.ProtoMajor == 1 &&
		resp.ContentLength < 0 &&
		!slices.Contains(resp.TransferEncoding, "chunked") &&
		!resp.Uncompressed
}

// teeIntoCache has resp's body stored under key as it is read (see teeBody). If the body exceeds the size limit, drop,
// if not nil, is called once to remove what it would have replaced.
func (t *cacheTransport) teeIntoCache(ctx context.Context, key string, req *http.Request, resp *http.Response, requestTime time.Time, gen urlGen, drop func(context.Context)) {
	header := resp.Header.Clone()
	stripUncacheable(header)
	entry := &CachedResponse{
		ETag:         resp.Header.Get(HeaderETag),
		LastModified: resp.Header.Get(HeaderLastModified),
		StatusCode:   resp.StatusCode,
		Header:       header,
		RequestTime:  requestTime,
		StoredAt:     t.now(),
		Uncompressed: resp.Uncompressed,
	}
	// A body shared by coalesced callers answers the request the first of them sent: it is stored once, by the first
	// caller to read it all, with that request's time.
	var claim func() bool

	if shared, ok := resp.Body.(*sharedBody); ok {
		if at := shared.requestTime(); !at.IsZero() {
			entry.RequestTime = at
		}

		claim = shared.claimStore
	}
	// The caller may cancel the request context right after reading the body; keep its values but not its cancellation
	// for the store.
	storeCtx := context.WithoutCancel(ctx)

	tee := &teeBody{
		rc:     resp.Body,
		limit:  t.maxBodySize,
		length: resp.ContentLength,
		onEOF: func(body []byte) {
			if claim != nil && !claim() {
				return
			}

			entry.Body = body
			t.store(storeCtx, key, req, entry, gen)
		},
	}
	if drop != nil {
		tee.onOverflow = func() { drop(storeCtx) }
	}

	attemptReportFrom(ctx).storing(tee.abandon)
	resp.Body = tee
}

// store stores entry, the response to req, under key, or, when it varies, under its variant's key, stamped with the
// Generation of the Vary marker under key (see lookup). The marker is read again here, not taken from the lookup for
// req, since an invalidation or a purge may have deleted it since: if it is there, with entry's fields and a
// Generation, entry joins it, and it is not written again, only renewed if the backend can (see renew); otherwise a
// marker with a new Generation replaces it, which leaves every variant stored before unreachable. If the marker can't
// be read, nothing is stored.
//
// Two stores of different variants that both find no marker each write one, and the variant of the store whose marker
// is overwritten is unreachable until it is fetched again; so is every variant once a marker expires or is evicted
// before them.
//
// Before that, the generation record of req's URL is read again: entry is stored, stamped with its Generation (as
// URLGeneration), only if it is still gen, the record that was there before req was sent (see lookup and
// ensureURLGeneration), and no invalidation of the URL by this transport has started since the lookup. A record
// deleted or replaced since (an invalidation or a purge while the response was in flight, or an eviction) means that
// entry may predate a change, so it is not stored; neither is it when the record can't be read. A store never writes
// the record, so an invalidation that lands after this read leaves entry unreachable. The record is renewed, if the
// backend can (see renew), so that it lives as long as the newest entry stored under it.
func (t *cacheTransport) store(ctx context.Context, key string, req *http.Request, entry *CachedResponse, gen urlGen) {
	// Like a Set, the Gets are bounded by the backend timeout alone: the response is in hand.
	gctx := withAttemptDeadline(context.WithoutCancel(ctx), time.Time{})

	if !t.urlCurrent(req, gen) {
		return
	}

	if cur := t.urlGeneration(gctx, req); !cur.read || cur.value != gen.value || !t.urlCurrent(req, gen) {
		return
	}

	t.renew(ctx, urlGenerationKey(req), req)

	stamped := *entry
	stamped.URLGeneration = gen.value

	entry = &stamped
	if fields, _ := varyFields(entry.Header); len(fields) > 0 {
		marker, ok, err := t.get(gctx, key)
		if err != nil {
			t.getFailed(ctx, req, err)
			return
		}

		var generation string
		if ok && marker != nil && marker.StatusCode == 0 && slices.Equal(marker.VaryFields, fields) {
			generation = marker.Generation
		}

		if generation != "" {
			t.renew(ctx, key, req)
		} else {
			generation = newGeneration()
			// StatusCode 0 marks it as not servable even if a backend drops VaryFields.
			t.set(ctx, key, req, &CachedResponse{VaryFields: fields, Generation: generation, StoredAt: entry.StoredAt})
		}

		variant := *entry
		variant.Generation = generation
		entry, key = &variant, variantKey(key, fields, req.Header)
	}

	if t.newerStored(gctx, key, req, entry, gen) {
		return
	}

	t.stores[t.urlStripe(req)].Add(1)
	t.set(ctx, key, req, entry)
}

// newerStored reports whether key holds a response to a later request than entry's: entry's body was read to the end
// after that response was stored, and the newer one is kept. The stored entry is read only when another response for
// req's URL may have been stored since the lookup (see urlGen.stores), so a store costs no extra backend call otherwise.
func (t *cacheTransport) newerStored(ctx context.Context, key string, req *http.Request, entry *CachedResponse, gen urlGen) bool {
	if t.stores[t.urlStripe(req)].Load() == gen.stores {
		return false
	}

	cur, ok, err := t.get(ctx, key)

	return err == nil && ok && cur != nil && cur.StatusCode != 0 && cur.RequestTime.After(entry.RequestTime)
}

// urlCurrent reports whether an entry may be stored under gen, a generation record read for req's URL: there was one,
// it could be read, and no invalidation of the URL by this transport has started, or is pending, since gen.epoch.
func (t *cacheTransport) urlCurrent(req *http.Request, gen urlGen) bool {
	stripe := t.urlStripe(req)
	return gen.read && gen.value != "" && t.epochs[stripe].Load() == gen.epoch && t.pending[stripe].Load() == 0
}

// newGeneration returns a random Generation for a new Vary marker or URL generation record.
func newGeneration() string {
	var b [generationBytes]byte
	rand.Read(b[:]) // never fails (see crypto/rand.Read).

	return hex.EncodeToString(b[:])
}

// renew renews the lifetime of the Vary marker or URL generation record under key, which an entry is being stored
// under, if the backend is a CacheRenewer (RedisCache, whose markers and records would otherwise expire however hot
// their entries are); neither is written again by a store (see store). It is bounded and skipped in a cool-off as set
// is, and counted as set is, and also on its own: cacheBackendCoolOffAfter renewals in a row that run past their budget
// start a cool-off, even if the Gets and Sets between them finish in time, so a backend whose renewals hang doesn't
// hold up every store forever.
func (t *cacheTransport) renew(ctx context.Context, key string, req *http.Request) {
	r, ok := t.cache.(CacheRenewer)
	if !ok || t.backendDown(ctx) {
		return
	}

	bctx, cancel := t.backendContext(ctx, false)
	defer cancel()

	err := r.Renew(bctx, key)
	if errors.Is(err, errors.ErrUnsupported) {
		return // nothing reached the backend.
	}

	t.checkTimeout(ctx, bctx)
	t.countOverrun(ctx, bctx, &t.renewOverruns)

	if err != nil {
		t.logger.WarnContext(ctx, "etag cache renewal failed", "url", req.URL.Redacted(), "error", err)
	}
}

func (t *cacheTransport) set(ctx context.Context, key string, req *http.Request, entry *CachedResponse) {
	if t.backendDown(ctx) {
		return
	}

	bctx, cancel := t.backendContext(ctx, false)
	defer cancel()
	defer t.checkTimeout(ctx, bctx)

	if err := t.cache.Set(bctx, key, entry); err != nil {
		t.logger.WarnContext(ctx, "etag cache set failed", "url", req.URL.Redacted(), "error", err)
	}
}

// teeBody stores the body once it is complete: when Read returns [io.EOF], or, for a body of known length, when it is
// closed after exactly that many bytes were read (json.Decoder, for one, stops at the end of the value and never sees
// [io.EOF] over HTTP/2). A body of unknown length is stored only when read to [io.EOF]; Close never reads. A body whose
// Read returned any other error is never stored, whatever it delivered before the error.
//
// The entry is stored at most once, in the goroutine whose Read or Close completed the body, so that call blocks on up
// to three backend calls, or five for a response that varies (see store), and one more when another entry for the URL
// may have been stored since the request was looked up, each bounded by the backend timeout
// (WithCacheBackendTimeout). A body that grows past limit is never stored; the Read that takes it past calls
// onOverflow, which deletes the entry the body would have replaced, one backend call more (or none, when the delete
// runs in the background). Close may be called while another goroutine is blocked in Read, to abort it: mu guards the
// state, but is never held across rc.Read, the store or onOverflow.
type teeBody struct {
	rc io.ReadCloser
	// <= 0 means no limit.
	limit int64

	// the response's ContentLength; < 0 if unknown.
	length int64

	onEOF func([]byte)

	// onOverflow, if not nil, is called once, in the Read that took the body past limit.
	onOverflow func()

	mu       sync.Mutex
	buf      bytes.Buffer
	overflow bool
	// a Read returned an error other than io.EOF.
	failed bool

	// the body was stored, or will never be.
	done bool
}

func (b *teeBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	b.mu.Lock()

	overflowed := false

	if n > 0 && !b.overflow && !b.done {
		if b.limit > 0 && int64(b.buf.Len()+n) > b.limit {
			b.overflow, overflowed = true, true
			b.buf = bytes.Buffer{}
		} else {
			b.buf.Write(p[:n])
		}
	}

	if err != nil && err != io.EOF {
		b.failed = true
	}

	body, store := b.finish(err == io.EOF)
	b.mu.Unlock()

	if overflowed && b.onOverflow != nil {
		b.onOverflow()
	}

	if store {
		b.onEOF(body)
	}

	return n, err
}

func (b *teeBody) Close() error {
	b.mu.Lock()
	body, store := b.finish(b.length >= 0 && int64(b.buf.Len()) == b.length)
	b.mu.Unlock()

	if store {
		b.onEOF(body)
	}

	return b.rc.Close()
}

// abandon makes sure the body is never stored: Do calls it, through its attemptReport, for a response it rejected.
func (b *teeBody) abandon() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.done = true
}

// finish reports whether the caller must store the body, which is complete if complete is true; it returns true once
// at most. Once done, buf is never written again, so the returned bytes may be used without mu. b.mu must be held.
func (b *teeBody) finish(complete bool) ([]byte, bool) {
	if !complete || b.done || b.overflow || b.failed {
		return nil, false
	}

	b.done = true

	return b.buf.Bytes(), true
}

func parseByteRange(header string, size int64) (byteRange, bool) {
	unit, spec, ok := strings.Cut(header, "=")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), "bytes") || strings.Contains(spec, ",") {
		return byteRange{}, false
	}

	first, last, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok {
		return byteRange{}, false
	}

	first, last = strings.TrimSpace(first), strings.TrimSpace(last)
	if first == "" { // suffix range: the last n bytes.
		n, ok := parseDigits(last)
		if !ok || n == 0 || size == 0 {
			return byteRange{}, false
		}

		return byteRange{max(size-n, 0), size - 1}, true
	}

	start, ok := parseDigits(first)
	if !ok || start >= size {
		return byteRange{}, false
	}

	end := size - 1

	if last != "" {
		e, ok := parseDigits(last)
		if !ok || e < start {
			return byteRange{}, false
		}

		end = min(e, end)
	}

	return byteRange{start, end}, true
}
