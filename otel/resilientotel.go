// Package resilientotel instruments a github.com/go-resilient/resilient Client with OpenTelemetry: a span per
// attempt, with the trace context propagated to the server, and metrics for attempt durations and retries (see
// Instrument).
//
// # Redirects
//
// A Client follows redirects inside an attempt, beneath its Middleware, so with a Client there is one span per attempt,
// covering the whole redirect chain. Its trace context and baggage are sent with every hop that stays within the first
// request's origin, but, like credentials, not with one that leaves it (see WithCrossOriginPropagation). An
// *[http.Client] from Client.StandardClient follows redirects itself, sending each hop through the Client as a call of
// its own: every same-origin hop gets its own span, while a cross-origin hop gets none, and sends no trace context,
// since the Client skips its Middleware for it; its duration is still recorded.
//
// # Retries
//
// A retried attempt's span has http.request.resend_count, the attempt's number (see resilient.AttemptFromContext). It
// counts retries only: redirects followed within an attempt aren't counted.
package resilientotel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/go-resilient/resilient"
)

// Option configures Instrument.
type Option func(*config)

type config struct {
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	propagator     propagation.TextMapPropagator
	// crossOrigin is set by WithCrossOriginPropagation.
	crossOrigin bool
	// redactor is set by WithURLRedactor.
	redactor func(*url.URL) *url.URL
}

// WithURLRedactor has f decide what spans record of a URL: url.full is what f returns for the URL of the request, and
// the URLs in an error's text are passed through f too. Use it when the URLs carry secrets Instrument doesn't know of,
// such as in a query parameter of your own or in the path. f gets a copy, which it may change and return; what it returns
// is still redacted as Instrument describes. When it returns nil, REDACTED is recorded in place of the URL. The
// server.address and server.port attributes are recorded whatever f returns. f must be safe for concurrent use.
func WithURLRedactor(f func(u *url.URL) *url.URL) Option {
	return func(c *config) { c.redactor = f }
}

// WithCrossOriginPropagation has the trace context and baggage sent on redirect hops to other origins too. By default
// Instrument adds the headers the propagator writes, and the W3C traceparent, tracestate and baggage, to the Client's
// SensitiveHeaders, so that, like credentials, they don't follow a redirect that leaves the first request's origin
// (see resilient.Client.SensitiveHeaders): baggage is application data, such as user or tenant identifiers, which a
// third-party redirect target has no use for. The trace then doesn't continue past such a hop. Use this option when
// redirects lead between services of your own on different origins, whose traces should join up.
func WithCrossOriginPropagation() Option {
	return func(c *config) { c.crossOrigin = true }
}

// WithTracerProvider sets the TracerProvider that creates the attempt spans. The default is otel.GetTracerProvider().
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(c *config) { c.tracerProvider = tp }
}

// WithMeterProvider sets the MeterProvider that creates the instruments. The default is otel.GetMeterProvider().
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) { c.meterProvider = mp }
}

// WithPropagator sets the propagator that injects the trace context into every attempt's request headers. The default
// is otel.GetTextMapPropagator(), which propagates nothing until one is set; pass propagation.TraceContext{} for the
// W3C traceparent and tracestate headers.
func WithPropagator(p propagation.TextMapPropagator) Option {
	return func(c *config) { c.propagator = p }
}

// Instrument returns a resilient.Option that instruments a Client with OpenTelemetry:
//
//   - A middleware, put ahead of (outside) any the Client already has, starts a client span for every attempt, a child
//     of the span in the request's context, named after the method and carrying the HTTP semantic conventions'
//     attributes (http.request.method, url.full with credentials and signatures redacted, server.address, server.port,
//     http.response.status_code, network.protocol.version and error.type). It injects the span's context into the
//     attempt's request headers with the propagator. The span ends when the attempt's response headers arrive, or it
//     fails; a status of 400 or more, or an error, marks it as an error. An error is recorded as an exception event
//     and in the status description with every URL in its text stripped of user info and query values.
//   - An AttemptHook records every attempt that was sent in the http.client.request.duration histogram, in seconds,
//     and every attempt followed by a retry in the http.client.request.retries counter, and adds an http.client.retry
//     event to the span in the call's context (the caller's span, not the attempt's, which has ended by then).
//
// An attempt that was never sent (see resilient.AttemptInfo.Sent) records no duration sample, and one whose context had
// already ended gets no span. The middleware can't tell in advance whether the attempt will reach the server, so an
// attempt that fails beneath it with an error wrapping resilient.ErrRequestNotSent (a BearerAuth token error, say) still
// gets a span, and so does an attempt the circuit breaker or the rate limiter refused that the ETag cache answers,
// since that answer goes through Middleware too. One they refused that the cache doesn't answer never reaches
// Middleware, is never sent and ends the call without a retry, so nothing records it: the call's error says why.
//
// error.type is the status code of a response of 400 or more, whatever error the attempt also has (such as one saying
// why it wasn't retried); otherwise it is "timeout" for an attempt that timed out (its context's deadline,
// Client.AttemptTimeout, or a [net.Error]'s Timeout), "canceled" for one whose context was cancelled, "circuit_open" and
// "rate_limited" for an error wrapping a refusal from beneath Middleware (by the circuit breaker or the rate limiter of
// a Client that is the HTTPClient's transport, through its StandardClient), and otherwise, as the semantic
// conventions have it, the type of the error, looked for beneath any [fmt.Errorf] wrapping and beneath *[url.Error] and
// *[net.OpError], so that a refused connection (*os.SyscallError), a DNS failure (*net.DNSError) and a TLS one differ.
//
// The hook is chained to the Client's existing AttemptHook, which is still called, after the instrumentation's: give
// resilient.WithAttemptHook before Instrument in resilient.New's options, since a WithAttemptHook after it replaces both.
//
// Applying Instrument to a Client that is already instrumented does nothing, whatever its options: the first
// instrumentation records every attempt once. A Client counts as instrumented while its AttemptHook is the one an
// Instrument installed and its Middleware still holds an Instrument middleware, so a Client made by copying an
// instrumented Client's fields is instrumented too, and records every attempt once. If the AttemptHook was replaced or
// wrapped since, Instrument instruments the Client again: it removes every Instrument middleware from Middleware
// before putting its own ahead of the rest, and an Instrument hook that its new hook calls, through the hook it wraps,
// records nothing for that attempt, so every attempt is still recorded once, by the new instrumentation. Two limits
// follow from how Instrument recognises its own: only direct elements of Middleware are recognised and removed, so an
// Instrument middleware that another middleware wraps, or that a middleware combining several holds, still runs and
// records its spans; and a hook that wraps an earlier Instrument hook must pass on the context it was called with (or
// one derived from it), since that is what tells the earlier hook the attempt was recorded. Applied to a nil Client,
// Instrument does nothing. Calls made with an attempt's context, or a hook call's (a token fetch in
// BearerAuth, a call from a middleware or an AttemptHook, or through a Client whose HTTPClient is another's
// StandardClient), are requests of their own, recorded by whatever instruments the Client that makes them.
func Instrument(opts ...Option) resilient.Option {
	return func(c *resilient.Client) {
		if c == nil || instrumented(c) {
			return
		}

		in := newInstrumentation(opts)
		mws := make([]resilient.Middleware, 0, len(c.Middleware)+1)
		mws = append(mws, in.newMiddleware())

		for _, mw := range c.Middleware {
			if !isFunc(mw, middlewareCode) {
				mws = append(mws, mw)
			}
		}

		c.Middleware = mws
		c.AttemptHook = in.newHook(c.AttemptHook)

		if !in.crossOrigin {
			// The headers the propagator writes leave with a redirect only as credentials do. The W3C ones are always
			// named: the global propagator may be set after Instrument, and its fields are only known then.
			c.SensitiveHeaders = slices.Concat(c.SensitiveHeaders, w3cPropagationHeaders, in.propagator.Fields())
		}
	}
}

// instrumented reports whether c is instrumented: its AttemptHook is one newHook made, and its Middleware holds one
// newMiddleware made.
func instrumented(c *resilient.Client) bool {
	if c.AttemptHook == nil || !isFunc(c.AttemptHook, hookCode) {
		return false
	}

	for _, mw := range c.Middleware {
		if isFunc(mw, middlewareCode) {
			return true
		}
	}

	return false
}

// isFunc reports whether f, a func, is a closure of the function literal whose code is at code.
func isFunc(f any, code uintptr) bool {
	v := reflect.ValueOf(f)
	return v.Kind() == reflect.Func && !v.IsNil() && v.Pointer() == code
}

// recordedKey is the context key under which a chainedHook marks the attempt it has recorded, for the hook it chains
// to: an earlier instrumentation's hook there records nothing for that attempt.
type recordedKey struct{}

// chainedHook records attempts with in, then calls prev.
type chainedHook struct {
	in   *instrumentation
	prev resilient.AttemptHook
}

// newHook returns an AttemptHook that records the attempt and then calls prev, if not nil, with a context marking the
// attempt as recorded. Every hook it returns has the same code, hookCode: a method value's.
func (in *instrumentation) newHook(prev resilient.AttemptHook) resilient.AttemptHook {
	return (&chainedHook{in: in, prev: prev}).call
}

func (h *chainedHook) call(ctx context.Context, info resilient.AttemptInfo) {
	if h.in != nil && ctx.Value(recordedKey{}) != info.Request {
		h.in.hook(ctx, info)
	}

	if h.prev != nil {
		h.prev(context.WithValue(ctx, recordedKey{}, info.Request), info)
	}
}

// newMiddleware returns the middleware that starts a span for every attempt. Every middleware it returns has the same
// code, middlewareCode: a method value's.
func (in *instrumentation) newMiddleware() resilient.Middleware {
	return in.middleware
}

type instrumentation struct {
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
	// crossOrigin is config.crossOrigin.
	crossOrigin bool
	// redactor is config.redactor.
	redactor func(*url.URL) *url.URL
	duration metric.Float64Histogram
	retries  metric.Int64Counter
}

func newInstrumentation(opts []Option) *instrumentation {
	cfg := config{}
	for _, opt := range opts {
		opt(&cfg)
	}

	if cfg.tracerProvider == nil {
		cfg.tracerProvider = otel.GetTracerProvider()
	}

	if cfg.meterProvider == nil {
		cfg.meterProvider = otel.GetMeterProvider()
	}

	if cfg.propagator == nil {
		cfg.propagator = otel.GetTextMapPropagator()
	}

	meter := cfg.meterProvider.Meter(scopeName, metric.WithSchemaURL(semconv.SchemaURL))

	duration, err := meter.Float64Histogram(durationMetric, metric.WithUnit(durationUnit),
		metric.WithDescription(durationDescription), metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		otel.Handle(err)
	}

	retries, err := meter.Int64Counter(retriesMetric, metric.WithUnit(retriesUnit),
		metric.WithDescription(retriesDescription))
	if err != nil {
		otel.Handle(err)
	}

	return &instrumentation{
		tracer:     cfg.tracerProvider.Tracer(scopeName, trace.WithSchemaURL(semconv.SchemaURL)),
		propagator: cfg.propagator,
		duration:   duration,
		retries:    retries,

		crossOrigin: cfg.crossOrigin,
		redactor:    cfg.redactor,
	}
}

func (in *instrumentation) middleware(next http.RoundTripper) http.RoundTripper {
	return resilient.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Context().Err() != nil {
			// It won't be sent.
			return next.RoundTrip(req)
		}

		method, name := methodAttr(req.Method)

		attrs := append(serverAttrs(req.URL), method, semconv.URLFull(in.redactURL(req.URL)))
		if n, ok := resilient.AttemptFromContext(req.Context()); ok && n > 0 {
			attrs = append(attrs, semconv.HTTPRequestResendCount(n))
		}

		ctx, span := in.tracer.Start(req.Context(), name, trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(attrs...))
		defer span.End()
		// A RoundTripper must not modify its request; inject into a copy.
		req = req.Clone(ctx)
		in.propagator.Inject(ctx, propagation.HeaderCarrier(req.Header))

		resp, err := next.RoundTrip(req)
		if resp != nil {
			span.SetAttributes(semconv.HTTPResponseStatusCode(resp.StatusCode),
				semconv.NetworkProtocolVersion(fmt.Sprintf("%d.%d", resp.ProtoMajor, resp.ProtoMinor)))
		}

		if et, ok := errorType(req.Context(), resp, err); ok {
			span.SetAttributes(et)

			desc := ""

			if err != nil {
				// Not RecordError, which records err.Error() as it is: net/http's errors quote the URL that failed.
				desc = in.redactErrorText(err.Error())
				span.AddEvent(semconv.ExceptionEventName, trace.WithAttributes(
					semconv.ExceptionType(errorTypeName(err)), semconv.ExceptionMessage(desc)))
			}

			span.SetStatus(codes.Error, desc)
		}

		return resp, err
	})
}

func (in *instrumentation) hook(ctx context.Context, info resilient.AttemptInfo) {
	if !info.Sent && !info.Retrying {
		return
	}

	method, _ := methodAttr(info.Request.Method)
	attrs := append(serverAttrs(info.Request.URL), method)

	var resultAttrs []attribute.KeyValue
	if info.StatusCode != 0 {
		resultAttrs = append(resultAttrs, semconv.HTTPResponseStatusCode(info.StatusCode))
	}

	var resp *http.Response
	if info.StatusCode != 0 {
		resp = &http.Response{StatusCode: info.StatusCode}
	}

	if et, ok := errorType(ctx, resp, info.Err); ok {
		resultAttrs = append(resultAttrs, et)
	}

	if info.Sent {
		all := append(append([]attribute.KeyValue(nil), attrs...), resultAttrs...)
		in.duration.Record(ctx, info.Duration.Seconds(), metric.WithAttributes(all...))
	}

	if info.Retrying {
		in.retries.Add(ctx, 1, metric.WithAttributes(attrs...))

		event := append([]attribute.KeyValue{
			semconv.HTTPRequestResendCount(info.Attempt + 1), retryWaitKey.Float64(info.Wait.Seconds()),
		}, resultAttrs...)
		trace.SpanFromContext(ctx).AddEvent(retryEvent, trace.WithAttributes(event...))
	}
}

// methodAttr returns the http.request.method attribute for method, and the span name.
func methodAttr(method string) (attribute.KeyValue, string) {
	if method == "" {
		method = http.MethodGet
	}

	if knownMethods[method] {
		return semconv.HTTPRequestMethodKey.String(method), method
	}

	return semconv.HTTPRequestMethodKey.String(otherMethod), otherSpanName
}

// serverAttrs returns server.address and server.port for u, with the scheme's default port when u has none.
func serverAttrs(u *url.URL) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, 2)
	attrs = append(attrs, semconv.ServerAddress(u.Hostname()))

	port, err := strconv.Atoi(u.Port())
	if err != nil {
		port = defaultPort
		if u.Scheme == schemeHTTPS {
			port = defaultPortTLS
		}
	}

	return append(attrs, semconv.ServerPort(port))
}

// errorType returns the error.type attribute for an attempt: the status code of a response of 400 or more, else what
// errorTypeOf says of err. ok is false for a success.
func errorType(ctx context.Context, resp *http.Response, err error) (attribute.KeyValue, bool) {
	switch {
	case resp != nil && resp.StatusCode >= http.StatusBadRequest:
		return semconv.ErrorTypeKey.String(strconv.Itoa(resp.StatusCode)), true
	case err != nil:
		return semconv.ErrorTypeKey.String(errorTypeOf(ctx, err)), true
	}

	return attribute.KeyValue{}, false
}

// errorTypeOf returns error.type for err, the error of an attempt whose request had ctx: a stable value for the errors
// the client knows, and otherwise the semantic conventions' default, the type of the error beneath any [fmt.Errorf],
// *[url.Error] and *[net.OpError] wrapping. AttemptTimeout cancels an attempt's context with resilient.ErrAttemptTimeout as
// its cause, which the transport reports as [context.Canceled]; ctx tells the two apart.
func errorTypeOf(ctx context.Context, err error) string {
	var nerr net.Error
	switch {
	case errors.Is(err, resilient.ErrCircuitOpen):
		return errorTypeCircuitOpen
	case errors.Is(err, resilient.ErrRateLimited):
		return errorTypeRateLimited
	case errors.Is(err, resilient.ErrAttemptTimeout), errors.Is(err, context.DeadlineExceeded),
		errors.As(err, &nerr) && nerr.Timeout(),
		errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), resilient.ErrAttemptTimeout):
		return errorTypeTimeout
	case errors.Is(err, context.Canceled):
		return errorTypeCanceled
	}

	var typed interface{ ErrorType() string }
	if !errors.As(err, &typed) {
		err = unwrapCause(err)
	}

	return semconv.ErrorType(err).Value.AsString()
}

// unwrapCause returns the error that [fmt.Errorf], *[url.Error] or *[net.OpError] wrapped in err, through any number of
// wrappings: for one that wraps several, the last, which by this module's convention is the cause, after marker errors
// such as resilient.ErrRequestNotSent.
func unwrapCause(err error) error {
	for {
		switch e := err.(type) {
		case *url.Error:
			if e.Err == nil {
				return err
			}

			err = e.Err

			continue
		case *net.OpError:
			if e.Err == nil {
				return err
			}

			err = e.Err

			continue
		}

		switch reflect.TypeOf(err) {
		case fmtWrapErrorType:
			next := errors.Unwrap(err)
			if next == nil {
				return err
			}

			err = next
		case fmtWrapErrorsType:
			errs := err.(interface{ Unwrap() []error }).Unwrap()
			if len(errs) == 0 || errs[len(errs)-1] == nil {
				return err
			}

			err = errs[len(errs)-1]
		default:
			return err
		}
	}
}

// redact returns a copy of u as the redactor of WithURLRedactor leaves it, or nil if it leaves nothing.
func (in *instrumentation) redact(u *url.URL) *url.URL {
	r := *u
	if in.redactor == nil {
		return &r
	}

	return in.redactor(&r)
}

// redactErrorText is the function redactErrorText, after the redactor of WithURLRedactor.
func (in *instrumentation) redactErrorText(s string) string {
	if in.redactor != nil {
		s = errorURLRe.ReplaceAllStringFunc(s, func(raw string) string {
			u, err := url.Parse(raw)
			if err != nil {
				return redacted
			}

			if u = in.redact(u); u == nil {
				return redacted
			}

			return u.String()
		})
	}

	return redactErrorText(s)
}

// redactURL is the function redactURL, after the redactor of WithURLRedactor.
func (in *instrumentation) redactURL(u *url.URL) string {
	if u = in.redact(u); u == nil {
		return redacted
	}

	return redactURL(u)
}

// redactErrorText returns s, an error's text, with every URL in it stripped of its user info and query values (keys
// are kept), so that a span's status and exception don't carry the secrets url.full redacts, nor others: net/http's
// errors quote the URL of the request or redirect hop that failed, a nested Client's RetryError quotes its own, and the
// hop's URL is never in url.full. This is stricter than url.full, which keeps the query values the semantic
// conventions don't list: error text is free-form, and a URL in it can be one the span never otherwise records.
func redactErrorText(s string) string {
	return errorURLRe.ReplaceAllStringFunc(s, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return redacted
		}

		if u.User != nil {
			u.User = url.User(redacted)
		}

		if u.RawQuery != "" {
			parts := strings.Split(u.RawQuery, "&")
			for i, p := range parts {
				if k, _, ok := strings.Cut(p, "="); ok {
					parts[i] = k + "=" + redacted
				}
			}

			u.RawQuery = strings.Join(parts, "&")
		}

		u.Fragment, u.RawFragment = "", ""

		return u.String()
	})
}

// errorTypeName names err's type as the SDK's RecordError does for exception.type.
func errorTypeName(err error) string {
	t := reflect.TypeOf(err)
	if t.PkgPath() == "" && t.Name() == "" {
		return t.String()
	}

	return t.PkgPath() + "." + t.Name()
}

// redactURL returns u for url.full: a username and password replaced by REDACTED, as are the values of query
// parameters that carry signatures (see sensitiveQueryParams).
func redactURL(u *url.URL) string {
	r := *u
	if r.User != nil {
		if _, ok := r.User.Password(); ok {
			r.User = url.UserPassword(redacted, redacted)
		} else {
			r.User = url.User(redacted)
		}
	}

	if r.RawQuery != "" {
		parts := strings.Split(r.RawQuery, "&")
		for i, p := range parts {
			if k, _, ok := strings.Cut(p, "="); ok && sensitiveQueryParams[k] {
				parts[i] = k + "=" + redacted
			}
		}

		r.RawQuery = strings.Join(parts, "&")
	}

	return r.String()
}
