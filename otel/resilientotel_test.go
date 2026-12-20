package resilientotel

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/go-resilient/resilient"
)

func TestSpanPerAttempt(t *testing.T) {
	srv := newSeqServer(t, 503, 500)
	h := newHarness(t)
	ctx, parent := h.tp.Tracer(testTracerName).Start(context.Background(), "caller")
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)

	u.User = url.UserPassword("user", "secret")
	u.Path = "/things"
	u.RawQuery = "sig=abc&page=2"
	resp, err := h.client(resilient.WithRetryMax(2)).GetWithContext(ctx, u.String())
	require.NoError(t, err)
	resp.Body.Close()
	parent.End()

	spans := h.clientSpans()
	require.Len(t, spans, 3)

	host, port, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)

	wantURL := "http://REDACTED:REDACTED@" + u.Host + "/things?sig=REDACTED&page=2"
	statuses := []int{503, 500, 200}
	parents := srv.traceparents()
	require.Len(t, parents, 3)

	for i, s := range spans {
		a := attrs(s.Attributes())
		assert.Equal(t, http.MethodGet, s.Name())
		assert.Equal(t, parent.SpanContext().SpanID(), s.Parent().SpanID(), "span %d parent", i)
		assert.Equal(t, http.MethodGet, a[semconv.HTTPRequestMethodKey].AsString())
		assert.Equal(t, wantURL, a[semconv.URLFullKey].AsString())
		assert.Equal(t, host, a[semconv.ServerAddressKey].AsString())
		assert.Equal(t, port, strconv.Itoa(int(a[semconv.ServerPortKey].AsInt64())))
		assert.Equal(t, int64(statuses[i]), a[semconv.HTTPResponseStatusCodeKey].AsInt64())

		if statuses[i] >= 400 {
			assert.Equal(t, strconv.Itoa(statuses[i]), a[semconv.ErrorTypeKey].AsString())
			assert.Equal(t, codes.Error, s.Status().Code)
		} else {
			assert.NotContains(t, a, semconv.ErrorTypeKey)
			assert.Equal(t, codes.Unset, s.Status().Code)
		}

		want := "00-" + s.SpanContext().TraceID().String() + "-" + s.SpanContext().SpanID().String() + "-01"
		assert.Equal(t, want, parents[i], "traceparent sent by attempt %d", i)
	}
}

func TestSpanTransportError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(srv.Close)
	h := newHarness(t)
	_, err := h.client(resilient.WithRetryMax(0)).Get(srv.URL)
	require.Error(t, err)

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	a := attrs(spans[0].Attributes())
	assert.NotContains(t, a, semconv.HTTPResponseStatusCodeKey)
	assert.NotEmpty(t, a[semconv.ErrorTypeKey].AsString())
	assert.Equal(t, codes.Error, spans[0].Status().Code)
}

func TestMetricsAndRetryEvents(t *testing.T) {
	cases := []struct {
		name        string
		seq         []int
		retries     int
		wantErr     bool
		wantByCode  map[int64]uint64
		wantRetries int64
	}{
		{name: "first time", retries: 2, wantByCode: map[int64]uint64{200: 1}},
		{name: "retried", seq: []int{503, 503}, retries: 2, wantByCode: map[int64]uint64{503: 2, 200: 1}, wantRetries: 2},
		{
			name: "exhausted", seq: []int{503, 503}, retries: 1, wantErr: true,
			wantByCode: map[int64]uint64{503: 2}, wantRetries: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newSeqServer(t, tc.seq...)
			h := newHarness(t)
			ctx, parent := h.tp.Tracer(testTracerName).Start(context.Background(), "caller")

			resp, err := h.client(resilient.WithRetryMax(tc.retries)).GetWithContext(ctx, srv.URL)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				resp.Body.Close()
			}

			parent.End()

			m := h.metrics(t)
			hist, ok := m[durationMetric].(metricdata.Histogram[float64])
			require.True(t, ok, "duration histogram")

			got := map[int64]uint64{}

			for _, dp := range hist.DataPoints {
				code, _ := dp.Attributes.Value(semconv.HTTPResponseStatusCodeKey)
				got[code.AsInt64()] += dp.Count
				method, _ := dp.Attributes.Value(semconv.HTTPRequestMethodKey)
				assert.Equal(t, http.MethodGet, method.AsString())
			}

			assert.Equal(t, tc.wantByCode, got)

			var retries int64

			if sum, ok := m[retriesMetric].(metricdata.Sum[int64]); ok {
				for _, dp := range sum.DataPoints {
					retries += dp.Value
				}
			}

			assert.Equal(t, tc.wantRetries, retries)

			var caller sdktrace.ReadOnlySpan

			for _, s := range h.spans.Ended() {
				if s.Name() == "caller" {
					caller = s
				}
			}

			require.NotNil(t, caller)

			var events int

			for _, e := range caller.Events() {
				if e.Name == retryEvent {
					events++
					a := attrs(e.Attributes)
					assert.Equal(t, int64(503), a[semconv.HTTPResponseStatusCodeKey].AsInt64())
					assert.Contains(t, a, retryWaitKey)
				}
			}

			assert.Equal(t, int(tc.wantRetries), events)
		})
	}
}

func TestChainsExistingHook(t *testing.T) {
	srv := newSeqServer(t, 503)
	h := newHarness(t)

	var (
		mu       sync.Mutex
		attempts []int
	)

	prev := func(_ context.Context, info resilient.AttemptInfo) {
		mu.Lock()
		defer mu.Unlock()

		attempts = append(attempts, info.Attempt)
	}
	resp, err := h.client(resilient.WithRetryMax(1), resilient.WithAttemptHook(prev)).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, []int{0, 1}, attempts, "earlier hook still called")
	assert.Len(t, h.clientSpans(), 2)
}

func TestDefaultsToGlobals(t *testing.T) {
	srv := newSeqServer(t)
	h := newHarness(t)
	prevTP, prevMP, prevProp := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()

	otel.SetTracerProvider(h.tp)
	otel.SetMeterProvider(h.mp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
	})

	resp, err := resilient.New(Instrument()).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	assert.NotEmpty(t, srv.traceparents()[0])
	_, ok := h.metrics(t)[durationMetric]
	assert.True(t, ok, "duration recorded through the global MeterProvider")
}

func TestNotSentAttemptNotRecorded(t *testing.T) {
	srv := newSeqServer(t)
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := h.client().GetWithContext(ctx, srv.URL)
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, h.clientSpans())
	assert.Zero(t, durationCount(t, h))
}

func TestCacheAnswerNotTimed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}

		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		w.Header().Set(resilient.HeaderETag, `"v1"`)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	h := newHarness(t)
	cb := resilient.NewCircuitBreaker(resilient.WithFailureThreshold(1))

	c := h.client(resilient.WithRetryMax(0), resilient.WithCircuitBreaker(cb),
		resilient.WithETagCache(resilient.NewMemoryCache(4), resilient.WithFreshness()))
	for _, p := range []string{"/x", "/x", "/fail", "/x"} {
		resp, err := c.Get(srv.URL + p)
		if p == "/fail" {
			require.Error(t, err)
			continue
		}

		require.NoError(t, err, p)

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	assert.Equal(t, uint64(2), durationCount(t, h), "only /x's first request and /fail reached the server")
}

func TestErrorTypeValues(t *testing.T) {
	custom := &customError{}

	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "canceled", err: &url.Error{Op: "Get", URL: "u", Err: context.Canceled}, want: errorTypeCanceled},
		{
			name: "deadline", err: fmt.Errorf("%w: %w", resilient.ErrRequestNotSent, context.DeadlineExceeded),
			want: errorTypeTimeout,
		},
		{name: "attempt timeout", err: fmt.Errorf("x: %w", resilient.ErrAttemptTimeout), want: errorTypeTimeout},
		{name: "net timeout", err: &url.Error{Op: "Get", URL: "u", Err: timeoutError{}}, want: errorTypeTimeout},
		{name: "circuit open", err: fmt.Errorf("%w: host", resilient.ErrCircuitOpen), want: errorTypeCircuitOpen},
		{name: "rate limited", err: fmt.Errorf("%w: wait", resilient.ErrRateLimited), want: errorTypeRateLimited},
		{name: "wrapped once", err: fmt.Errorf("x: %w", custom), want: "*resilientotel.customError"},
		{
			name: "wrapped twice", err: fmt.Errorf("%w: %w", resilient.ErrRequestNotSent, custom),
			want: "*resilientotel.customError",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kv, ok := errorType(context.Background(), nil, tc.err)
			require.True(t, ok)
			assert.Equal(t, tc.want, kv.Value.AsString())
		})
	}
}

func TestAttemptTimeoutErrorType(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	h := newHarness(t)
	_, err := h.client(resilient.WithRetryMax(0), resilient.WithAttemptTimeout(50*time.Millisecond)).Get(srv.URL)
	require.ErrorIs(t, err, resilient.ErrAttemptTimeout)

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	assert.Equal(t, errorTypeTimeout, attrs(spans[0].Attributes())[semconv.ErrorTypeKey].AsString())
	hist, ok := h.metrics(t)[durationMetric].(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, hist.DataPoints, 1)
	et, _ := hist.DataPoints[0].Attributes.Value(semconv.ErrorTypeKey)
	assert.Equal(t, errorTypeTimeout, et.AsString())
}

func TestInstrumentTwice(t *testing.T) {
	srv := newSeqServer(t, 503)
	h := newHarness(t)
	ins := Instrument(WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithPropagator(propagation.TraceContext{}))

	var hooked int

	c := resilient.New(resilient.WithRetryWait(time.Millisecond, 2*time.Millisecond),
		resilient.WithAttemptHook(func(context.Context, resilient.AttemptInfo) { hooked++ }), ins, ins)
	ctx, parent := h.tp.Tracer(testTracerName).Start(context.Background(), "caller")
	resp, err := c.GetWithContext(ctx, srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	parent.End()

	spans := h.clientSpans()
	require.Len(t, spans, 2)

	parents := srv.traceparents()

	for i, s := range spans {
		assert.Equal(t, parent.SpanContext().SpanID(), s.Parent().SpanID(), "span %d parent", i)
		want := "00-" + s.SpanContext().TraceID().String() + "-" + s.SpanContext().SpanID().String() + "-01"
		assert.Equal(t, want, parents[i], "traceparent sent by attempt %d", i)
	}

	assert.Equal(t, uint64(2), durationCount(t, h))
	sum, ok := h.metrics(t)[retriesMetric].(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(1), sum.DataPoints[0].Value)

	var events int

	for _, s := range h.spans.Ended() {
		for _, e := range s.Events() {
			if e.Name == retryEvent {
				events++
			}
		}
	}

	assert.Equal(t, 1, events)
	assert.Equal(t, 2, hooked, "the Client's own hook is still called once per attempt")
}

func TestResendCount(t *testing.T) {
	srv := newSeqServer(t, 503, 503)
	h := newHarness(t)
	resp, err := h.client(resilient.WithRetryMax(2)).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()

	spans := h.clientSpans()
	require.Len(t, spans, 3)
	assert.NotContains(t, attrs(spans[0].Attributes()), semconv.HTTPRequestResendCountKey)

	for i, s := range spans[1:] {
		assert.Equal(t, int64(i+1), attrs(s.Attributes())[semconv.HTTPRequestResendCountKey].AsInt64())
	}
}

func TestRedirectSpans(t *testing.T) {
	var (
		mu      sync.Mutex
		parents []string
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		parents = append(parents, r.Header.Get(resilient.HeaderTraceparent))
		mu.Unlock()
		http.Redirect(w, r, "/b", http.StatusFound)
	})
	mux.HandleFunc("/b", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		parents = append(parents, r.Header.Get(resilient.HeaderTraceparent))
		mu.Unlock()
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	h := newHarness(t)
	resp, err := h.client().Get(srv.URL + "/a")
	require.NoError(t, err)
	resp.Body.Close()

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	want := "00-" + spans[0].SpanContext().TraceID().String() + "-" + spans[0].SpanContext().SpanID().String() + "-01"
	assert.Equal(t, []string{want, want}, parents)

	h = newHarness(t)
	parents = nil
	resp, err = h.client().StandardClient().Get(srv.URL + "/a")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Len(t, h.clientSpans(), 2)
}

func TestNestedCallsInstrumented(t *testing.T) {
	t.Run("token fetch through another client", func(t *testing.T) {
		api, auth := newSeqServer(t), newSeqServer(t)
		hAuth, hAPI := newHarness(t), newHarness(t)
		authClient := hAuth.client()
		src := tokenFunc(func(ctx context.Context, _ string) (string, error) {
			get(t, authClient, ctx, auth.URL)
			return "token", nil
		})
		get(t, hAPI.client(resilient.WithMiddleware(resilient.BearerAuth(src))), context.Background(), api.URL)
		assert.Len(t, hAPI.clientSpans(), 1)
		assert.Equal(t, uint64(1), durationCount(t, hAPI))
		require.Len(t, hAuth.clientSpans(), 1)
		assert.Equal(t, uint64(1), durationCount(t, hAuth))
		assert.NotEmpty(t, auth.traceparents()[0])
	})
	t.Run("from a middleware, through the same client", func(t *testing.T) {
		api := newSeqServer(t)
		h := newHarness(t)

		var c *resilient.Client

		pre := func(next http.RoundTripper) http.RoundTripper {
			return resilient.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/pre" {
					get(t, c, req.Context(), api.URL+"/pre")
				}

				return next.RoundTrip(req)
			})
		}
		c = h.client(resilient.WithMiddleware(pre))
		get(t, c, context.Background(), api.URL+"/main")
		assert.Len(t, h.clientSpans(), 2)
		assert.Equal(t, uint64(2), durationCount(t, h))
	})
	t.Run("through another client's StandardClient", func(t *testing.T) {
		api := newSeqServer(t)
		hInner, hOuter := newHarness(t), newHarness(t)
		outer := hOuter.client(resilient.WithHTTPClient(hInner.client().StandardClient()))
		get(t, outer, context.Background(), api.URL)

		for name, h := range map[string]*harness{"outer": hOuter, "inner": hInner} {
			assert.Len(t, h.clientSpans(), 1, name)
			assert.Equal(t, uint64(1), durationCount(t, h), name)
		}
	})
	t.Run("from the Client's AttemptHook", func(t *testing.T) {
		api := newSeqServer(t)
		hReporter, h := newHarness(t), newHarness(t)
		reporter := hReporter.client()
		c := h.client(resilient.WithAttemptHook(func(ctx context.Context, _ resilient.AttemptInfo) {
			get(t, reporter, ctx, api.URL+"/report")
		}))
		get(t, c, context.Background(), api.URL)
		assert.Len(t, hReporter.clientSpans(), 1)
		assert.Equal(t, uint64(1), durationCount(t, hReporter))
	})
	t.Run("with the response's request's context", func(t *testing.T) {
		api := newSeqServer(t)
		h := newHarness(t)
		c := h.client()
		req, err := resilient.NewRequest(http.MethodGet, api.URL+"/page1", nil)
		require.NoError(t, err)
		req.SetResponseHandler(func(resp *http.Response) error {
			get(t, c, resp.Request.Context(), api.URL+"/page2")
			return nil
		})
		resp, err := c.DoRequest(req)
		require.NoError(t, err)
		resp.Body.Close()
		assert.Len(t, h.clientSpans(), 2)
		assert.Equal(t, uint64(2), durationCount(t, h))
	})
}

func TestInstrumentTwiceOtherProviders(t *testing.T) {
	srv := newSeqServer(t, 503)
	first, second := newHarness(t), newHarness(t)
	c := resilient.New(resilient.WithRetryWait(time.Millisecond, 2*time.Millisecond), resilient.WithRetryMax(1),
		Instrument(WithTracerProvider(first.tp), WithMeterProvider(first.mp)),
		Instrument(WithTracerProvider(second.tp), WithMeterProvider(second.mp)))
	get(t, c, context.Background(), srv.URL)
	assert.Len(t, first.clientSpans(), 2)
	assert.Equal(t, uint64(2), durationCount(t, first))
	assert.Empty(t, second.clientSpans())
	assert.Zero(t, durationCount(t, second))
}

func TestDurationErrorTypePrefersStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(resilient.HeaderRetryAfter, "3600")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	h := newHarness(t)
	_, err := h.client(resilient.WithRetryMax(2)).Get(srv.URL)
	require.ErrorIs(t, err, resilient.ErrRetryAfterTooLong)

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	assert.Equal(t, "503", attrs(spans[0].Attributes())[semconv.ErrorTypeKey].AsString())
	hist, ok := h.metrics(t)[durationMetric].(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, hist.DataPoints, 1)
	et, _ := hist.DataPoints[0].Attributes.Value(semconv.ErrorTypeKey)
	assert.Equal(t, "503", et.AsString())
}

func TestErrorTypeTransportErrors(t *testing.T) {
	opErr := func(err error) error {
		return &url.Error{Op: "Get", URL: "u", Err: &net.OpError{Op: "dial", Net: "tcp", Err: err}}
	}

	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "refused", err: opErr(os.NewSyscallError("connect", syscall.ECONNREFUSED)), want: "*os.SyscallError"},
		{name: "dns", err: opErr(&net.DNSError{Err: "no such host", Name: "x.test"}), want: "*net.DNSError"},
		{
			name: "tls", err: &url.Error{Op: "Get", URL: "u", Err: fmt.Errorf("x: %w", &tls.CertificateVerificationError{})},
			want: "*tls.CertificateVerificationError",
		},
		{
			name: "not sent", err: fmt.Errorf("%w: %w", resilient.ErrRequestNotSent, opErr(&customError{})),
			want: "*resilientotel.customError",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kv, ok := errorType(context.Background(), nil, tc.err)
			require.True(t, ok)
			assert.Equal(t, tc.want, kv.Value.AsString())
		})
	}

	h := newHarness(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	_, err = h.client(resilient.WithRetryMax(0)).Get("http://" + addr)
	require.Error(t, err)

	spans := h.clientSpans()
	require.Len(t, spans, 1)
	assert.Equal(t, "*os.SyscallError", attrs(spans[0].Attributes())[semconv.ErrorTypeKey].AsString())
}

func TestInstrumentNilClient(t *testing.T) {
	assert.NotPanics(t, func() { Instrument()(nil) })
}

func TestInstrumentAfterHookReplaced(t *testing.T) {
	for _, wrap := range []bool{false, true} {
		t.Run(fmt.Sprintf("wrapped=%v", wrap), func(t *testing.T) {
			srv := newSeqServer(t, 503)
			h := newHarness(t)
			c := h.client(resilient.WithRetryMax(1))

			var hooked int

			prev := c.AttemptHook
			c.AttemptHook = func(ctx context.Context, info resilient.AttemptInfo) {
				hooked++

				if wrap {
					prev(ctx, info)
				}
			}
			Instrument(WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithPropagator(propagation.TraceContext{}))(c)
			get(t, c, context.Background(), srv.URL)
			assert.Len(t, h.clientSpans(), 2)
			assert.Equal(t, uint64(2), durationCount(t, h))
			assert.Equal(t, 2, hooked)
		})
	}
}

func TestInstrumentCopiedClient(t *testing.T) {
	srv := newSeqServer(t, 503)
	h := newHarness(t)
	orig := h.client(resilient.WithRetryMax(1))
	c := &resilient.Client{
		HTTPClient: orig.HTTPClient, RetryWaitMin: orig.RetryWaitMin, RetryWaitMax: orig.RetryWaitMax,
		RetryMax: orig.RetryMax, Middleware: orig.Middleware, AttemptHook: orig.AttemptHook,
	}
	Instrument(WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithPropagator(propagation.TraceContext{}))(c)
	get(t, c, context.Background(), srv.URL)
	assert.Len(t, h.clientSpans(), 2)
	assert.Equal(t, uint64(2), durationCount(t, h))
}

func TestInstrumentRecognisesOnlyItsOwn(t *testing.T) {
	var f foreign
	assert.False(t, isFunc(resilient.Middleware(f.middleware), middlewareCode))
	assert.False(t, isFunc(resilient.AttemptHook(f.call), hookCode))
	assert.False(t, isFunc(resilient.AttemptHook(func(context.Context, resilient.AttemptInfo) {}), hookCode))
	assert.False(t, isFunc(resilient.AttemptHook(nil), hookCode))

	in := newInstrumentation(nil)
	assert.True(t, isFunc(in.newMiddleware(), middlewareCode))
	assert.True(t, isFunc(in.newHook(nil), hookCode))

	c := &resilient.Client{Middleware: []resilient.Middleware{f.middleware}, AttemptHook: f.call}
	Instrument()(c)
	require.Len(t, c.Middleware, 2)
	assert.True(t, isFunc(c.Middleware[0], middlewareCode))
	assert.False(t, isFunc(c.Middleware[1], middlewareCode))
	assert.True(t, isFunc(c.AttemptHook, hookCode))
}

type seqServer struct {
	*httptest.Server
	mu      sync.Mutex
	seq     []int
	parents []string
}

func newSeqServer(t *testing.T, seq ...int) *seqServer {
	t.Helper()

	s := &seqServer{seq: seq}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.parents = append(s.parents, r.Header.Get(resilient.HeaderTraceparent))

		code := http.StatusOK
		if len(s.seq) > 0 {
			code, s.seq = s.seq[0], s.seq[1:]
		}
		s.mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(s.Close)

	return s
}

func (s *seqServer) traceparents() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.parents...)
}

type harness struct {
	spans  *tracetest.SpanRecorder
	tp     *sdktrace.TracerProvider
	reader *sdkmetric.ManualReader
	mp     *sdkmetric.MeterProvider
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	h := &harness{spans: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader()}
	h.tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(h.spans))
	h.mp = sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader))

	t.Cleanup(func() {
		_ = h.tp.Shutdown(context.Background())
		_ = h.mp.Shutdown(context.Background())
	})

	return h
}

func (h *harness) client(opts ...resilient.Option) *resilient.Client {
	base := make([]resilient.Option, 0, len(opts)+2)
	base = append(base, resilient.WithRetryWait(time.Millisecond, 2*time.Millisecond))
	base = append(base, opts...)
	base = append(base, Instrument(
		WithTracerProvider(h.tp), WithMeterProvider(h.mp), WithPropagator(propagation.TraceContext{}),
	))

	return resilient.New(base...)
}

func (h *harness) clientSpans() []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, s := range h.spans.Ended() {
		if s.SpanKind() == trace.SpanKindClient {
			out = append(out, s)
		}
	}

	return out
}

func (h *harness) metrics(t *testing.T) map[string]metricdata.Aggregation {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, h.reader.Collect(context.Background(), &rm))

	out := map[string]metricdata.Aggregation{}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m.Data
		}
	}

	return out
}

func attrs(kvs []attribute.KeyValue) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range kvs {
		out[kv.Key] = kv.Value
	}

	return out
}

func durationCount(t *testing.T, h *harness) uint64 {
	t.Helper()

	var n uint64

	if hist, ok := h.metrics(t)[durationMetric].(metricdata.Histogram[float64]); ok {
		for _, dp := range hist.DataPoints {
			n += dp.Count
		}
	}

	return n
}

type timeoutError struct{}

func (timeoutError) Error() string { return "i/o timeout" }

func (timeoutError) Timeout() bool { return true }

func (timeoutError) Temporary() bool { return true }

type customError struct{}

func (*customError) Error() string { return "custom" }

type tokenFunc func(ctx context.Context, rejected string) (string, error)

func (f tokenFunc) Token(ctx context.Context, rejected string) (string, error) {
	return f(ctx, rejected)
}

func get(t *testing.T, c *resilient.Client, ctx context.Context, url string) {
	t.Helper()

	resp, err := c.GetWithContext(ctx, url)
	require.NoError(t, err)

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

type foreign struct{}

func (foreign) middleware(next http.RoundTripper) http.RoundTripper { return next }

func (foreign) call(context.Context, resilient.AttemptInfo) {}
