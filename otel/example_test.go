package resilientotel_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-resilient/resilient"

	resilientotel "github.com/go-resilient/resilient/otel"
)

func ExampleInstrument() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println("server got traceparent:", r.Header.Get(resilient.HeaderTraceparent) != "")

		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	spans := tracetest.NewSpanRecorder()

	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	reader := sdkmetric.NewManualReader()

	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	c := resilient.New(
		resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond),
		resilientotel.Instrument(
			resilientotel.WithTracerProvider(tp),
			resilientotel.WithMeterProvider(mp),
			resilientotel.WithPropagator(propagation.TraceContext{}),
		),
	)

	resp, err := c.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}

	resp.Body.Close()

	for _, s := range spans.Ended() {
		var status int64

		for _, kv := range s.Attributes() {
			if kv.Key == "http.response.status_code" {
				status = kv.Value.AsInt64()
			}
		}

		fmt.Printf("span %q: status %d (%s)\n", s.Name(), status, s.Status().Code)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		fmt.Println(err)
		return
	}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				var n int64
				for _, dp := range data.DataPoints {
					n += dp.Value
				}

				fmt.Println(m.Name, n)
			case metricdata.Histogram[float64]:
				var n uint64
				for _, dp := range data.DataPoints {
					n += dp.Count
				}

				fmt.Println(m.Name, "samples:", n)
			}
		}
	}
	// Output:
	// server got traceparent: true
	// server got traceparent: true
	// span "GET": status 503 (Error)
	// span "GET": status 200 (Unset)
	// http.client.request.duration samples: 2
	// http.client.request.retries 1
}
