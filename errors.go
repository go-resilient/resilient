package resilient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrBodyTooLarge is wrapped by the error returned when a response body exceeds Client.MaxResponseBodySize.
var ErrBodyTooLarge = errors.New("client: response body too large")

// ErrBodyAssigned is wrapped by the error Do, Request.BodyBytes and Request.WriteTo return when a Request's Body or
// GetBody has been assigned directly; such a body can't be replayed, so set it with Request.SetBody.
var ErrBodyAssigned = errors.New("client: Request.Body or GetBody was assigned directly")

// ErrNoTokenFetch is returned by CachedTokenSource.Token when the source has no fetch func, as in a zero
// CachedTokenSource; make one with NewCachedTokenSource.
var ErrNoTokenFetch = errors.New("client: CachedTokenSource has no fetch func; use NewCachedTokenSource")

// ErrCircuitOpen is wrapped by the error returned when a circuit breaker refuses a request.
var ErrCircuitOpen = errors.New("client: circuit open")

var errServedFromCache = fmt.Errorf("%w: served from cache", ErrRequestNotSent)

// ErrRetryBudgetExhausted is wrapped by the error Do returns when the retry budget denies a retry.
var ErrRetryBudgetExhausted = errors.New("client: retry budget exhausted")

var errCacheBackendTimeout = errors.New("client: cache backend timed out")

// ErrAttemptTimeout is wrapped by the error of an attempt that exceeded Client.AttemptTimeout. That error also wraps
// [context.DeadlineExceeded] and is a [net.Error] whose Timeout method reports true.
var ErrAttemptTimeout = errors.New("client: attempt timed out")

// ErrRetryAfterTooLong is wrapped by the *RetryError returned when a server's Retry-After exceeds Client.RetryAfterMax.
var ErrRetryAfterTooLong = errors.New("client: Retry-After exceeds RetryAfterMax")

var errRequestCanceled = errors.New("net/http: request canceled")

var errCoalescedGoexit = errors.New("client: coalesced request's transport called runtime.Goexit")

var errCoalescedBodyGoexit = errors.New("client: coalesced response body's Read called runtime.Goexit")

var errCoalescedLag = errors.New("client: coalesced body reader fell more than MaxBodySize behind")

// ErrCorruptCacheEntry is wrapped by DecodeCachedResponse errors.
var ErrCorruptCacheEntry = errors.New("client: corrupt cache entry")

// ErrCacheEntryVersion is wrapped, with ErrCorruptCacheEntry, by the DecodeCachedResponse error for an entry in another
// version of the format, written by an older or newer release of this package. A backend shared between releases
// should treat it as a miss but leave the entry in place: the release that wrote it may still be running (in a rolling
// deploy, say), and the next Set replaces it.
var ErrCacheEntryVersion = errors.New("client: cache entry in another format version")

// ErrNilResponse is the error of a request whose transport, beneath a cache transport, returned neither a response nor
// an error, which the [http.RoundTripper] contract doesn't allow.
var ErrNilResponse = errors.New("client: RoundTripper returned a nil *http.Response with a nil error")

// redirectRefusedError marks the error of an attempt whose redirect the HTTPClient's CheckRedirect refused, so that
// DefaultRetryPolicy doesn't retry it. It reads and matches ([errors.Is], [errors.As]) as the error it wraps.
type redirectRefusedError struct {
	err error
}

func (e *redirectRefusedError) Error() string { return e.err.Error() }

func (e *redirectRefusedError) Unwrap() error { return e.err }

// ErrRequestNotSent marks an attempt that failed before reaching the server, e.g. BearerAuth failing to get a token, or
// an attempt whose context ended (AttemptTimeout, Timeout, cancellation) before the middleware chain handed it to
// HTTPClient. Middleware can wrap it into its own errors. Such attempts are not counted by the circuit breaker and are
// safe to retry whatever the request method.
var ErrRequestNotSent = errors.New("client: request not sent")

// ErrRateLimited is wrapped by the error returned when a rate limiter would have to wait longer than allowed.
var ErrRateLimited = errors.New("client: rate limited")

// ErrRedirectBlocked is wrapped by the error returned when Client.RedirectPolicy refuses a redirect. It is not retried.
var ErrRedirectBlocked = errors.New("client: redirect blocked")

// ErrSSRFBlocked is wrapped by the error returned when the guard installed by WithSSRFGuard refuses to connect to an
// address. It is not retried, and Client.CheckRetry is not asked about it.
var ErrSSRFBlocked = errors.New("client: blocked by SSRF guard")

// errNoOfflineAnswer is the error of a refused request (see Client.sendOffline) that the cache can't answer from a
// stored entry.
var errNoOfflineAnswer = fmt.Errorf("%w: no cached response to serve offline", ErrRequestNotSent)

// ErrNoCache is wrapped by the error Client.PurgeCache and Client.ClearCache return when the Client has no cache: it
// was made without WithETagCache, or its HTTPClient was replaced since.
var ErrNoCache = errors.New("client: no cache")

// errPurged is what the cache answers the request Client.PurgeCache sends through Middleware, which it never sends on.
var errPurged = fmt.Errorf("%w: cache purge", ErrRequestNotSent)

// errCacheBackendSkipped is the error get returns during a cool-off.
var errCacheBackendSkipped = errors.New("client: cache backend skipped during cool-off")

// RetryError is returned by Do when retries are exhausted, when a server's Retry-After exceeds Client.RetryAfterMax
// (Err wraps ErrRetryAfterTooLong), or when the request's context ends after at least one attempt has been retried or
// is waiting to be; in that case Err wraps the context's error, so [errors.Is] with [context.Canceled] or
// [context.DeadlineExceeded] still works.
//
// When the last attempt got a response, Header and Body hold its header and the first bytes of its body, so a caller
// can see why the server refused. Do reads them before disposing of the response, with a plain read bounded in size and
// time: a body that fits is read to its end, so its HTTP/1 connection may be reused, even after a 5xx (see DoRequest).
// They are nil when the last attempt got no response, as after a transport error, or when the context ended during the
// wait before a retry.
type RetryError struct {
	Method string
	// URL is the request's URL, with any password redacted.
	URL string

	Attempts int
	// StatusCode is the status of the last response, or 0 if there was none.
	StatusCode int

	// RetryAfter is the last response's Retry-After, if it had a valid one.
	RetryAfter time.Duration

	// Header is the last response's header, or nil if the last attempt got no response.
	Header http.Header

	// Body holds the first bytes of the last response's body: at most 64 KiB, or Client.MaxResponseBodySize if that is
	// smaller, and fewer if reading it ended first, at the earliest of the call's context, what was left of the
	// attempt's Client.AttemptTimeout and, with no AttemptTimeout, 2 seconds. It is nil if the last attempt got no
	// response, and empty if the response had no body.
	Body []byte

	// Err is the last transport or CheckRetry error, and may be nil.
	Err error
}

// Error describes the request and why it was given up on.
func (e *RetryError) Error() string {
	var reason string

	switch {
	case e.Err != nil:
		reason = e.Err.Error()
	case e.StatusCode != 0:
		reason = fmt.Sprintf("last status %d %s", e.StatusCode, http.StatusText(e.StatusCode))
	default:
		reason = "unknown error"
	}

	return fmt.Sprintf("%s %s giving up after %d attempt(s): %s", e.Method, e.URL, e.Attempts, reason)
}

// Unwrap returns the last attempt's error, if any.
func (e *RetryError) Unwrap() error { return e.Err }

// Timeout reports whether Err is a timeout (it wraps an error whose Timeout method reports true, such as an attempt
// that exceeded Client.AttemptTimeout, or [context.DeadlineExceeded]), so that a *[url.Error] wrapping a RetryError, as
// StandardClient returns, reports the timeout too.
func (e *RetryError) Timeout() bool {
	var t interface{ Timeout() bool }
	return errors.As(e.Err, &t) && t.Timeout() || errors.Is(e.Err, context.DeadlineExceeded)
}

// errTrailingJSON is DoJSON's decoding error for a body with more than whitespace after its JSON value.
var errTrailingJSON = errors.New("unexpected data after the JSON value")
