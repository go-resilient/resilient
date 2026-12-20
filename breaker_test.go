package resilient

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCircuitBreakerTripsAfterConsecutiveFailures(t *testing.T) {
	var changes []string

	b, _ := newTestBreaker(WithFailureThreshold(3), WithStateChangeHook(func(host string, from, to CircuitState) {
		changes = append(changes, host+" "+from.String()+"->"+to.String())
	}))

	req := getReq(t, hostA+"/x")
	for range 3 {
		mustAllow(t, b, req)(nil, errBoom)
	}

	_, err := b.Allow(req)
	require.ErrorIs(t, err, ErrCircuitOpen, "Allow after 3 failures")
	assert.Equal(t, CircuitOpen, b.State(hostA))
	assert.Equal(t, []string{hostA + " closed->open"}, changes, "hook calls")
}

func TestCircuitBreakerSuccessResetsCount(t *testing.T) {
	b, _ := newTestBreaker(WithFailureThreshold(3))
	req := getReq(t, hostA)

	for _, fail := range []bool{true, true, false, true, true} {
		if fail {
			mustAllow(t, b, req)(nil, errBoom)
		} else {
			mustAllow(t, b, req)(status(200), nil)
		}
	}

	require.Equal(t, CircuitClosed, b.State(hostA), "a success between failures must reset the count")
}

func TestDefaultIsFailure(t *testing.T) {
	req := getReq(t, hostA)

	testCases := []struct {
		name            string
		resp            *http.Response
		err             error
		expectedFailure bool
	}{
		{name: "transport error", resp: nil, err: errBoom, expectedFailure: true},
		{name: "500", resp: status(500), err: nil, expectedFailure: true},
		{name: "503", resp: status(503), err: nil, expectedFailure: true},
		{name: "200", resp: status(200), err: nil, expectedFailure: false},
		{name: "404", resp: status(404), err: nil, expectedFailure: false},
		{name: "429", resp: status(429), err: nil, expectedFailure: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedFailure, DefaultIsFailure(req, tc.resp, tc.err))
		})
	}
}

func TestCircuitBreakerHalfOpenProbeSuccessCloses(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(1), WithOpenDuration(30*time.Second))
	req := getReq(t, hostA)
	mustAllow(t, b, req)(nil, errBoom)
	clk.advance(29 * time.Second)

	_, err := b.Allow(req)
	require.ErrorIs(t, err, ErrCircuitOpen, "circuit closed before the open duration passed")
	clk.advance(time.Second)
	assert.Equal(t, CircuitHalfOpen, b.State(hostA), "want half-open once the open duration passed")
	probe := mustAllow(t, b, req)
	_, err = b.Allow(req)
	require.ErrorIs(t, err, ErrCircuitOpen, "second request admitted while the single probe is in flight")
	probe(status(200), nil)
	require.Equal(t, CircuitClosed, b.State(hostA), "want closed after a successful probe")
	mustAllow(t, b, req)
}

func TestCircuitBreakerHalfOpenProbeFailureReopens(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(1), WithOpenDuration(10*time.Second))
	req := getReq(t, hostA)
	mustAllow(t, b, req)(nil, errBoom)
	clk.advance(10 * time.Second)
	mustAllow(t, b, req)(status(502), nil)
	_, err := b.Allow(req)
	require.ErrorIs(t, err, ErrCircuitOpen, "after failed probe")
	require.Equal(t, CircuitOpen, b.State(hostA), "after failed probe")
	clk.advance(10 * time.Second)
	mustAllow(t, b, req)
}

func TestCircuitBreakerHalfOpenProbes(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(1), WithHalfOpenProbes(2))
	req := getReq(t, hostA)
	mustAllow(t, b, req)(nil, errBoom)
	clk.advance(30 * time.Second)
	mustAllow(t, b, req)
	mustAllow(t, b, req)
	_, err := b.Allow(req)
	require.ErrorIs(t, err, ErrCircuitOpen, "third probe admitted with 2 allowed")
}

func TestCircuitBreakerIgnoresCallerCancellation(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(1))
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := getReq(t, hostA).WithContext(ctx)

	done := mustAllow(t, b, cancelled)

	cancel()
	done(nil, context.Canceled)
	require.Equal(t, CircuitClosed, b.State(hostA), "caller cancellation counted as a failure")

	mustAllow(t, b, getReq(t, hostA))(nil, errBoom)
	clk.advance(30 * time.Second)

	ctx2, cancel2 := context.WithCancel(context.Background())
	probe := mustAllow(t, b, getReq(t, hostA).WithContext(ctx2))

	cancel2()
	probe(nil, context.Canceled)
	mustAllow(t, b, getReq(t, hostA))
}

func TestCircuitBreakerDoneIsIdempotent(t *testing.T) {
	b, _ := newTestBreaker(WithFailureThreshold(2))
	done := mustAllow(t, b, getReq(t, hostA))
	done(nil, errBoom)
	done(nil, errBoom)
	require.Equal(t, CircuitClosed, b.State(hostA), "calling done twice counted two failures")
}

func TestCircuitBreakerIgnoresStaleResults(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(1))
	req := getReq(t, hostA)
	early := mustAllow(t, b, req)
	mustAllow(t, b, req)(nil, errBoom)
	clk.advance(30 * time.Second)

	probe := mustAllow(t, b, req)

	early(nil, errBoom)
	require.Equal(t, CircuitHalfOpen, b.State(hostA), "stale result changed state")
	probe(status(200), nil)
	require.Equal(t, CircuitClosed, b.State(hostA))
}

func TestCircuitBreakerIsPerHost(t *testing.T) {
	b, _ := newTestBreaker(WithFailureThreshold(1))
	mustAllow(t, b, getReq(t, "http://A.test/x"))(nil, errBoom)
	_, err := b.Allow(getReq(t, "http://a.TEST/y"))
	require.ErrorIs(t, err, ErrCircuitOpen, "host key should be case-insensitive")
	mustAllow(t, b, getReq(t, "http://b.test/"))
	mustAllow(t, b, getReq(t, "http://a.test:8080/"))
	mustAllow(t, b, getReq(t, "https://a.test/"))
}

func TestCircuitBreakerCustomPredicate(t *testing.T) {
	b, _ := newTestBreaker(WithFailureThreshold(1), WithFailurePredicate(func(_ *http.Request, resp *http.Response, err error) bool {
		return resp != nil && resp.StatusCode == 429
	}))
	mustAllow(t, b, getReq(t, hostA))(nil, errBoom)
	require.Equal(t, CircuitClosed, b.State(hostA), "custom predicate ignored")
	mustAllow(t, b, getReq(t, hostA))(status(429), nil)
	require.Equal(t, CircuitOpen, b.State(hostA), "custom predicate ignored")
}

func TestCircuitBreakerDefaults(t *testing.T) {
	b := NewCircuitBreaker(WithFailureThreshold(0), WithOpenDuration(-1), WithHalfOpenProbes(0), WithFailurePredicate(nil))
	require.Equal(t, 5, b.threshold, "invalid options should keep defaults")
	require.Equal(t, 30*time.Second, b.openDuration, "invalid options should keep defaults")
	require.Equal(t, 1, b.probes, "invalid options should keep defaults")
	require.NotNil(t, b.isFailure, "invalid options should keep defaults")
	assert.Equal(t, "unknown", CircuitState(99).String(), "unknown state String")
}

func TestCircuitBreakerConcurrent(t *testing.T) {
	b := NewCircuitBreaker(WithFailureThreshold(3), WithOpenDuration(time.Millisecond))

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			req, _ := http.NewRequest(http.MethodGet, hostA, nil)
			for i := range 200 {
				if done, err := b.Allow(req); err == nil {
					if (g+i)%3 == 0 {
						done(nil, errBoom)
					} else {
						done(status(200), nil)
					}
				}

				_ = b.State(hostA)
			}
		}()
	}

	wg.Wait()
}

func TestCircuitBreakerForgetsHealthyHosts(t *testing.T) {
	b, _ := newTestBreaker(WithFailureThreshold(3))

	for i := range 100 {
		req := getReq(t, fmt.Sprintf("http://h%d.test", i))
		mustAllow(t, b, req)(status(200), nil)
	}

	flaky := getReq(t, "http://flaky.test")
	mustAllow(t, b, flaky)(nil, errBoom)
	mustAllow(t, b, flaky)(status(200), nil)
	b.mu.Lock()
	n := len(b.hosts)
	b.mu.Unlock()
	require.Equal(t, 0, n, "circuits kept for healthy hosts")
}

var _ CircuitBreaker = (*HostCircuitBreaker)(nil)

func getReq(t *testing.T, rawURL string) *http.Request {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	require.NoError(t, err)

	return req
}

func mustAllow(t *testing.T, b CircuitBreaker, req *http.Request) func(*http.Response, error) {
	t.Helper()

	done, err := b.Allow(req)
	require.NoError(t, err, "Allow")

	return done
}

func newTestBreaker(opts ...CircuitBreakerOption) (*HostCircuitBreaker, *fakeClock) {
	clk := newFakeClock()
	b := NewCircuitBreaker(opts...)
	b.now = clk.now

	return b, clk
}

func status(code int) *http.Response { return &http.Response{StatusCode: code} }
