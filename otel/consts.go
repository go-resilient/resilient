package resilientotel

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"regexp"

	"go.opentelemetry.io/otel/attribute"
)

// scopeName is the instrumentation scope of the tracer and the meter.
const scopeName = "github.com/go-resilient/resilient/otel"

// Instrument names, units and descriptions.
const (
	durationMetric      = "http.client.request.duration"
	durationUnit        = "s"
	durationDescription = "Duration of HTTP client requests, one per attempt."

	retriesMetric      = "http.client.request.retries"
	retriesUnit        = "{retry}"
	retriesDescription = "Number of HTTP client attempts that were followed by a retry."
)

// retryEvent is the name of the span event added to the caller's span for every retry.
const retryEvent = "http.client.retry"

// retryWaitKey is the retry event's attribute holding the backoff before the retry, in seconds.
const retryWaitKey = attribute.Key("http.client.retry.wait")

// redacted replaces credentials in url.full, as the semantic conventions ask.
const redacted = "REDACTED"

// otherMethod and otherSpanName stand for a method the semantic conventions don't know, in http.request.method and
// the span name.
const (
	otherMethod   = "_OTHER"
	otherSpanName = "HTTP"
)

// server.port when the URL has none.
const (
	defaultPort    = 80
	defaultPortTLS = 443
	schemeHTTPS    = "https"
)

// durationBuckets are the semantic conventions' recommended bucket boundaries for http.client.request.duration.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// w3cPropagationHeaders are the headers the W3C TraceContext and Baggage propagators write.
var w3cPropagationHeaders = []string{"Traceparent", "Tracestate", "Baggage"}

// errorURLRe matches a URL in error text: a scheme, "://" and everything up to a space or a quote.
var errorURLRe = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"'<>]+`)

// sensitiveQueryParams are query parameters whose values url.full redacts, as the semantic conventions (v1.45.0, the
// version semconv imports) list them; like them, it is case-sensitive.
var sensitiveQueryParams = map[string]bool{
	"X-Amz-Signature":      true,
	"X-Amz-Credential":     true,
	"X-Amz-Security-Token": true,
	"AWSAccessKeyId":       true,
	"Signature":            true,
	"sig":                  true,
	"X-Goog-Signature":     true,
}

// knownMethods are the methods http.request.method keeps as they are.
var knownMethods = map[string]bool{
	http.MethodConnect: true,
	http.MethodDelete:  true,
	http.MethodGet:     true,
	http.MethodHead:    true,
	http.MethodOptions: true,
	http.MethodPatch:   true,
	http.MethodPost:    true,
	http.MethodPut:     true,
	http.MethodTrace:   true,
}

// error.type values for errors the client knows (see errorTypeOf).
const (
	errorTypeTimeout     = "timeout"
	errorTypeCanceled    = "canceled"
	errorTypeCircuitOpen = "circuit_open"
	errorTypeRateLimited = "rate_limited"
)

// The types of [fmt.Errorf]'s errors wrapping one error and several, which errorTypeOf looks beneath.
var (
	fmtWrapErrorType  = reflect.TypeOf(fmt.Errorf("%w", errors.New("")))
	fmtWrapErrorsType = reflect.TypeOf(fmt.Errorf("%w%w", errors.New(""), errors.New("")))
)

// hookCode and middlewareCode are the code of the hooks newHook makes and of the middlewares newMiddleware makes, by
// which Instrument tells whether a Client is instrumented (see instrumented).
var (
	hookCode       = reflect.ValueOf((*instrumentation)(nil).newHook(nil)).Pointer()
	middlewareCode = reflect.ValueOf((*instrumentation)(nil).newMiddleware()).Pointer()
)
