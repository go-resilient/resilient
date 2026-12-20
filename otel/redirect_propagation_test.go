package resilientotel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"

	"github.com/go-resilient/resilient"
)

func TestCrossOriginRedirectGetsNoTraceContext(t *testing.T) {
	w3c := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

	cases := map[string]struct {
		opts []Option
		sent bool
	}{
		"default":           {opts: []Option{WithPropagator(w3c)}},
		"global propagator": {},
		"opted in":          {opts: []Option{WithPropagator(w3c), WithCrossOriginPropagation()}, sent: true},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			start, headers := redirectPair(t)

			c := resilient.New(resilient.WithRetryMax(0), resilient.WithRetryWait(time.Millisecond, time.Millisecond),
				Instrument(append([]Option{WithTracerProvider(h.tp), WithMeterProvider(h.mp)}, tc.opts...)...))

			if tc.opts == nil {
				setGlobalPropagator(t, w3c)
			}

			resp, err := c.GetWithContext(baggageContext(t, h), start)
			require.NoError(t, err)
			resp.Body.Close()

			first, target := headers()
			for _, name := range []string{"Traceparent", "Baggage"} {
				assert.NotEmpty(t, first.Get(name), "the first request's %s", name)

				if tc.sent {
					assert.Equal(t, first.Get(name), target.Get(name), "the cross-origin hop's %s", name)
				} else {
					assert.Empty(t, target.Get(name), "the cross-origin hop's %s", name)
				}
			}
		})
	}
}

func redirectPair(t *testing.T) (start string, headers func() (first, target http.Header)) {
	t.Helper()

	var first, target http.Header

	b := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { target = r.Header.Clone() }))
	t.Cleanup(b.Close)

	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first = r.Header.Clone()
		http.Redirect(w, r, b.URL+"/landing", http.StatusFound)
	}))
	t.Cleanup(a.Close)

	return a.URL + "/start", func() (http.Header, http.Header) { return first, target }
}

func baggageContext(t *testing.T, h *harness) context.Context {
	t.Helper()

	m, err := baggage.NewMember("session.id", "s3cr3t")
	require.NoError(t, err)

	bag, err := baggage.New(m)
	require.NoError(t, err)

	ctx, span := h.tp.Tracer("test").Start(baggage.ContextWithBaggage(context.Background(), bag), "caller")

	t.Cleanup(func() { span.End() })

	return ctx
}

func setGlobalPropagator(t *testing.T, p propagation.TextMapPropagator) {
	t.Helper()

	prev := otel.GetTextMapPropagator()

	otel.SetTextMapPropagator(p)
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
}
