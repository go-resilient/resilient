package resilient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrepareRetryURLChangeIsPerAttempt(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()

		seen = append(seen, r.URL.RawQuery)
		mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	c := New(WithRetryMax(2), WithRetryWait(time.Millisecond, time.Millisecond), WithPrepareRetry(func(r *http.Request) error {
		q := r.URL.Query()
		q.Add("sig", "x")
		r.URL.RawQuery = q.Encode()
		r.URL.User = url.UserPassword("u", "p")

		return nil
	}))

	req, err := NewRequest(http.MethodGet, srv.URL+"/?a=1", nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.DoRequest(req); err == nil {
		t.Fatal("want an error after retries")
	}

	mu.Lock()
	defer mu.Unlock()

	if want := []string{"a=1", "a=1&sig=x", "a=1&sig=x"}; !slices.Equal(seen, want) {
		t.Errorf("server saw queries %q, want %q", seen, want)
	}

	if req.URL.RawQuery != "a=1" || req.URL.User != nil {
		t.Errorf("caller's URL changed to %s", req.URL)
	}
}

func TestExhaustedRetriesReleaseLastAttempt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	var (
		mu   sync.Mutex
		ctxs []context.Context
	)

	capture := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()

			ctxs = append(ctxs, r.Context())
			mu.Unlock()

			return next.RoundTrip(r)
		})
	}
	c := New(WithTimeout(0), WithAttemptTimeout(time.Minute), WithRetryMax(2),
		WithRetryWait(time.Millisecond, time.Millisecond), WithMiddleware(capture))

	parent, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, err := NewRequestWithContext(parent, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.DoRequest(req); err == nil {
		t.Fatal("want an error after retries")
	}

	mu.Lock()
	defer mu.Unlock()

	if len(ctxs) != 3 {
		t.Fatalf("got %d attempts, want 3", len(ctxs))
	}

	for i, ctx := range ctxs {
		if ctx.Err() == nil {
			t.Errorf("attempt %d's context is still live after Do returned", i)
		}
	}
}

func TestZeroValueHostCircuitBreaker(t *testing.T) {
	var b HostCircuitBreaker

	req := httptest.NewRequest(http.MethodGet, "http://h.example/", nil)
	for i := range 5 {
		done, err := b.Allow(req)
		if err != nil {
			t.Fatalf("attempt %d refused: %v", i, err)
		}

		done(nil, errors.New("dial failed"))
	}

	if _, err := b.Allow(req); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("after 5 failures got %v, want ErrCircuitOpen", err)
	}

	if got := b.State("http://h.example"); got != CircuitOpen {
		t.Fatalf("state %v, want open", got)
	}
}

func TestZeroValueHeaderRateLimiter(t *testing.T) {
	var l HeaderRateLimiter

	req := httptest.NewRequest(http.MethodGet, "http://h.example/", nil)
	if err := l.Wait(context.Background(), req); err != nil {
		t.Fatal(err)
	}

	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"30"}}}
	l.Update(req, resp)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if err := l.Wait(ctx, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait during a 30s pause got %v, want it to wait until the context ends", err)
	}
}

func TestZeroValueWindowRetryBudget(t *testing.T) {
	var b WindowRetryBudget
	b.Request()

	for i := range 100 {
		if !b.TryRetry() {
			t.Fatalf("retry %d refused", i)
		}
	}

	if b.TryRetry() {
		t.Fatal("retry 101 allowed; want the default budget of 100 + 20% of 1 request")
	}
}

func TestZeroValueCachedTokenSource(t *testing.T) {
	var s CachedTokenSource

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if _, err := s.Token(ctx, ""); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want an error saying there is no fetch func", err)
	}

	if _, err := NewCachedTokenSource(nil).Token(ctx, ""); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want an error saying there is no fetch func", err)
	}
}

func TestNilResponseBodyFromMiddleware(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusServiceUnavailable)

	noBody := func(http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: int(status.Load()), Header: http.Header{}, Request: r}, nil
		})
	}

	c := New(WithRetryMax(1), WithRetryWait(time.Millisecond, time.Millisecond), WithMiddleware(noBody))
	if _, err := c.Get("http://example.invalid/"); err == nil {
		t.Fatal("want an error after retries")
	}

	c.ErrorHandler = PassthroughErrorHandler

	resp, err := c.Get("http://example.invalid/")
	if err != nil {
		t.Fatal(err)
	}

	if resp.Body == nil {
		t.Fatal("Do returned a nil Body")
	}

	resp.Body.Close()

	status.Store(http.StatusOK)

	var out map[string]any
	if _, err := c.JSON(context.Background(), http.MethodGet, "http://example.invalid/", nil, &out); err != nil {
		t.Fatal(err)
	}

	status.Store(http.StatusNotFound)

	var he *HTTPError
	if _, err := c.JSON(context.Background(), http.MethodGet, "http://example.invalid/", nil, &out); !errors.As(err, &he) {
		t.Fatalf("got %v, want an *HTTPError", err)
	}
}

func TestDrainBodyNil(t *testing.T) {
	drainBody(nil)
}

func TestBodyLimitWithUnusedResponseHandler(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Transfer-Encoding", "chunked")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(make([]byte, 50000))
	}))
	defer srv.Close()

	c := New(WithRetryMax(1), WithRetryWait(time.Millisecond, time.Millisecond), WithMaxResponseBodySize(1000),
		WithErrorHandler(PassthroughErrorHandler))

	for _, timeouts := range []bool{true, false} {
		if !timeouts {
			c.Timeout, c.AttemptTimeout = 0, 0
		}

		req, err := NewRequest(http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}

		ran := false

		req.SetResponseHandler(func(*http.Response) error { ran = true; return nil })

		resp, err := c.DoRequest(req)
		if err != nil {
			t.Fatal(err)
		}

		n, rerr := io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if ran {
			t.Error("the handler ran for a retried response")
		}

		if !errors.Is(rerr, ErrBodyTooLarge) || n > 1000 {
			t.Errorf("timeouts=%v: read %d bytes, err %v; want at most 1000 and ErrBodyTooLarge", timeouts, n, rerr)
		}
	}
}

func TestBodyLimitAppliedOnceWithResponseHandler(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(make([]byte, 600))
	}))
	defer srv.Close()

	c := New(WithMaxResponseBodySize(1000))

	req, err := NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}

	req.SetResponseHandler(func(resp *http.Response) error {
		_, err := io.CopyN(io.Discard, resp.Body, 500)
		return err
	})

	resp, err := c.DoRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if n, err := io.Copy(io.Discard, resp.Body); err != nil || n != 100 {
		t.Fatalf("read the rest: %d bytes, err %v; want 100 and no error", n, err)
	}
}

func TestAttemptTimeoutErrorIsATimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	check := func(name string, err error) {
		t.Helper()

		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Errorf("%s: %v: no net.Error with Timeout() true in the chain", name, err)
		}

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: %v: not context.DeadlineExceeded", name, err)
		}

		if !errors.Is(err, ErrAttemptTimeout) {
			t.Errorf("%s: %v: not ErrAttemptTimeout", name, err)
		}
	}

	for _, retries := range []int{0, 1} {
		c := New(WithAttemptTimeout(20*time.Millisecond), WithRetryMax(retries), WithRetryWait(time.Millisecond, time.Millisecond))
		_, err := c.Get(srv.URL)
		check(fmt.Sprintf("Do with %d retries", retries), err)

		_, err = c.StandardClient().Get(srv.URL)
		check(fmt.Sprintf("StandardClient with %d retries", retries), err)

		var uerr *url.Error
		if !errors.As(err, &uerr) || !uerr.Timeout() {
			t.Errorf("StandardClient with %d retries: %v: *url.Error doesn't report Timeout()", retries, err)
		}
	}
}

func TestRetryErrorTimeout(t *testing.T) {
	if (&RetryError{StatusCode: 503}).Timeout() {
		t.Error("a RetryError for a 503 reports Timeout()")
	}

	if !(&RetryError{Err: context.DeadlineExceeded}).Timeout() {
		t.Error("a RetryError for a deadline doesn't report Timeout()")
	}
}

func TestCircuitBreakerSweepsIdleHosts(t *testing.T) {
	b, clk := newTestBreaker(WithFailureThreshold(2))
	fail := func(host string) {
		t.Helper()

		done, err := b.Allow(httptest.NewRequest(http.MethodGet, "http://"+host+"/", nil))
		if err != nil {
			t.Fatalf("%s refused: %v", host, err)
		}

		done(nil, errors.New("dial failed"))
	}
	fail("open.example")
	fail("open.example")

	for i := range 10000 {
		fail(fmt.Sprintf("h%d.example", i))
	}

	clk.advance(time.Minute + time.Second)
	fail("recent.example")
	fail("recent.example")

	for i := range 100 {
		fail(fmt.Sprintf("late%d.example", i))
	}

	b.mu.Lock()
	n := len(b.hosts)
	_, keptRecent := b.hosts["http://recent.example"]
	_, keptOld := b.hosts["http://open.example"]
	b.mu.Unlock()

	if n > 200 {
		t.Errorf("tracking %d hosts after 10000 one-off failures went idle, want ~102", n)
	}

	if !keptRecent || keptOld {
		t.Errorf("kept recent open circuit: %v (want true); kept long-expired open circuit: %v (want false)", keptRecent, keptOld)
	}

	if got := b.State("http://recent.example"); got != CircuitOpen {
		t.Errorf("recent circuit is %v, want open", got)
	}
}

func TestBaseURLQueryIsMerged(t *testing.T) {
	var (
		mu  sync.Mutex
		got string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = r.URL.RequestURI()
		mu.Unlock()
	}))
	defer srv.Close()

	c := New(WithBaseURL(srv.URL + "/v1?api-version=2&tenant=a"))
	for _, tc := range []struct{ ref, want string }{
		{"users", "/v1/users?api-version=2&tenant=a"},
		{"users?x=1&x=2", "/v1/users?x=1&x=2&api-version=2&tenant=a"},
		{"users?api-version=3", "/v1/users?api-version=3&tenant=a"},
		{"/root", "/root?api-version=2&tenant=a"},
		{"", "/v1/?api-version=2&tenant=a"},
	} {
		resp, err := c.Get(tc.ref)
		if err != nil {
			t.Fatalf("%q: %v", tc.ref, err)
		}

		resp.Body.Close()
		mu.Lock()
		if got != tc.want {
			t.Errorf("%q requested %q, want %q", tc.ref, got, tc.want)
		}
		mu.Unlock()
	}
}

func TestFirstAttemptContextErrorDescribesRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name string
		c    *Client
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"caller deadline", New(WithTimeout(0), WithAttemptTimeout(0)), func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 20*time.Millisecond)
		}, context.DeadlineExceeded},
		{"Client.Timeout", New(WithTimeout(20 * time.Millisecond)), func() (context.Context, context.CancelFunc) {
			return context.WithCancel(context.Background())
		}, context.DeadlineExceeded},
		{"caller cancel", New(), func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(20*time.Millisecond, cancel)

			return ctx, cancel
		}, context.Canceled},
	} {
		ctx, cancel := tc.ctx()

		req, err := NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/path", nil)
		if err != nil {
			t.Fatal(err)
		}

		_, err = tc.c.DoRequest(req)

		cancel()

		var uerr *url.Error
		if !errors.As(err, &uerr) || uerr.URL != srv.URL+"/path" {
			t.Errorf("%s: got %v (%T), want a *url.Error for the request", tc.name, err, err)
		}

		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want it to match %v", tc.name, err, tc.want)
		}
	}
}

func TestAssignedRequestBodyFailsLoudly(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer srv.Close()

	c := New()

	for name, assign := range map[string]func(*Request){
		"Body":     func(r *Request) { r.Body = io.NopCloser(strings.NewReader("payload")); r.ContentLength = 7 },
		"nil Body": func(r *Request) { r.Body = nil },
		"GetBody": func(r *Request) {
			r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("other")), nil }
		},
	} {
		req, err := NewRequest(http.MethodPost, srv.URL, "original")
		if err != nil {
			t.Fatal(err)
		}

		assign(req)

		if _, err := c.DoRequest(req); err == nil || !strings.Contains(err.Error(), "SetBody") {
			t.Errorf("%s: got %v, want an error pointing to SetBody", name, err)
		}

		if _, err := req.BodyBytes(); err == nil {
			t.Errorf("%s: BodyBytes returned no error", name)
		}
	}

	if n := hits.Load(); n != 0 {
		t.Errorf("server got %d requests, want 0", n)
	}

	req, err := NewRequest(http.MethodPost, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := req.SetBody("payload"); err != nil {
		t.Fatal(err)
	}

	resp, err := c.DoRequest(req.WithContext(context.Background()))
	if err != nil {
		t.Fatal(err)
	}

	resp.Body.Close()
}

func TestDoJSONRetriesTruncatedBody(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, `{"a":`)
			w.(http.Flusher).Flush()
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()

			return
		}

		_, _ = io.WriteString(w, `{"a":1}`)
	}))
	defer srv.Close()

	c := New(WithRetryWait(time.Millisecond, time.Millisecond))
	out := map[string]any{"default": true}

	resp, err := c.JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
	if err != nil {
		t.Fatal(err)
	}

	if resp == nil || hits.Load() != 2 || out["a"] != float64(1) || out["default"] != true {
		t.Fatalf("hits=%d out=%v; want 2 hits and the second body decoded over the defaults", hits.Load(), out)
	}
}

func TestDoJSONDoesNotRetryInvalidJSON(t *testing.T) {
	for name, body := range map[string]string{"syntax": `{"a":}`, "type": `{"a":"not a number"}`} {
		var hits atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)

			_, _ = io.WriteString(w, body)
		}))
		c := New(WithRetryWait(time.Millisecond, time.Millisecond))

		var out struct{ A int }

		resp, err := c.JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
		srv.Close()

		if err == nil || !strings.Contains(err.Error(), "decoding response") || resp == nil {
			t.Errorf("%s: got resp=%v err=%v; want the response and a decoding error", name, resp != nil, err)
		}

		if n := hits.Load(); n != 1 {
			t.Errorf("%s: server hit %d times, want 1", name, n)
		}
	}
}

func TestHarmlessBodyAssignmentsAreAccepted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/echo", http.StatusTemporaryRedirect)
			return
		}

		_, _ = io.Copy(w, r.Body)
	}))
	defer srv.Close()

	c := New()

	req, _ := NewRequest(http.MethodGet, srv.URL+"/echo", nil)
	req.Body = http.NoBody

	resp, err := c.DoRequest(req)
	if err != nil {
		t.Fatalf("Body = http.NoBody on a bodiless request: %v", err)
	}

	resp.Body.Close()

	if b, err := req.BodyBytes(); b != nil || err != nil {
		t.Fatalf("BodyBytes %q, %v", b, err)
	}

	req, _ = NewRequest(http.MethodPost, srv.URL+"/echo", "payload")

	req.GetBody = nil
	for i := range 2 {
		resp, err = c.DoRequest(req)
		if err != nil {
			t.Fatalf("Do %d with GetBody cleared: %v", i, err)
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if string(b) != "payload" {
			t.Fatalf("Do %d with GetBody cleared sent %q", i, b)
		}
	}

	if b, err := req.BodyBytes(); string(b) != "payload" || err != nil {
		t.Fatalf("BodyBytes %q, %v", b, err)
	}

	req, _ = NewRequest(http.MethodPost, srv.URL+"/echo", nil)

	req.Body = io.NopCloser(strings.NewReader("lost"))
	if _, err := c.DoRequest(req); !errors.Is(err, ErrBodyAssigned) {
		t.Fatalf("got %v, want ErrBodyAssigned", err)
	}
}

func TestFirstAttemptErrorsAreURLErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(500 * time.Millisecond):
		}
	}))
	defer srv.Close()

	u := strings.Replace(srv.URL, "http://", "http://user:pw@", 1) + "/p?q=1"
	wantURL := strings.Replace(srv.URL, "http://", "http://user:***@", 1) + "/p?q=1"

	blockingMW := WithMiddleware(func(http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
	})
	for _, tc := range []struct {
		name, method string
		c            *Client
		timeout      time.Duration
		op           string
		want         []error
		timeoutErr   bool
	}{
		{"middleware bare context error", "PROPFIND", New(blockingMW), 20 * time.Millisecond, "Propfind", []error{context.DeadlineExceeded}, true},
		{"POST AttemptTimeout", http.MethodPost, New(WithAttemptTimeout(20 * time.Millisecond)), 0, "Post", []error{ErrAttemptTimeout, context.DeadlineExceeded}, true},
		{"limiter context error", http.MethodPost, New(WithRateLimiter(cancelledLimiter{})), -1, "Post", []error{context.Canceled}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())

			switch {
			case tc.timeout > 0:
				ctx, cancel = context.WithTimeout(context.Background(), tc.timeout)
			case tc.timeout < 0:
				cancel()
			}

			defer cancel()

			var body any
			if tc.method == http.MethodPost {
				body = "x"
			}

			req, err := NewRequestWithContext(ctx, tc.method, u, body)
			if err != nil {
				t.Fatal(err)
			}

			_, err = tc.c.DoRequest(req)

			var uerr *url.Error
			if !errors.As(err, &uerr) || uerr.Op != tc.op || uerr.URL != wantURL {
				t.Fatalf("got %v (%T), want a *url.Error with Op %q and URL %q", err, err, tc.op, wantURL)
			}

			for _, want := range tc.want {
				if !errors.Is(err, want) {
					t.Errorf("got %v, want it to match %v", err, want)
				}
			}

			if uerr.Timeout() != tc.timeoutErr {
				t.Errorf("Timeout() = %v", uerr.Timeout())
			}
		})
	}
}

func TestDoJSONReturnsResponseWithReadError(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("X-Request-Id", "42")

		if r.URL.Path == "/syntax" {
			_, _ = io.WriteString(w, `{"a":}`)
			return
		}

		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, `{"a":`)
	}))
	defer srv.Close()

	c := New(WithRetryWait(time.Millisecond, time.Millisecond))

	var out struct{ A int }

	resp, err := c.JSON(context.Background(), http.MethodPost, srv.URL, map[string]int{"x": 1}, &out)
	if !errors.Is(err, io.ErrUnexpectedEOF) || !strings.Contains(err.Error(), "client: reading response") {
		t.Fatalf("got %v, want a reading error wrapping io.ErrUnexpectedEOF", err)
	}

	if resp == nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Request-Id") != "42" {
		t.Fatalf("got resp %v, want the 200 alongside the error", resp)
	}

	if _, rerr := resp.Body.Read(make([]byte, 1)); rerr == nil {
		t.Fatal("the body is still readable")
	}

	if n := hits.Load(); n != 1 {
		t.Fatalf("server hit %d times, want 1 (a POST is not retried)", n)
	}

	resp, err = c.JSON(context.Background(), http.MethodGet, srv.URL+"/syntax", nil, &out)

	var serr *json.SyntaxError
	if resp == nil || !errors.As(err, &serr) || !strings.Contains(err.Error(), "client: decoding response") {
		t.Fatalf("got resp=%v err=%v, want the response and a decoding error wrapping *json.SyntaxError", resp != nil, err)
	}
}

func TestBodyLimitAppliesWhenErrorHandlerReturnsResponseAndError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.(http.Flusher).Flush()
		_, _ = w.Write(make([]byte, 5000))
	}))
	defer srv.Close()

	handlerErr := errors.New("both")
	for _, timeouts := range []bool{true, false} {
		c := New(WithMaxResponseBodySize(1000), WithRetryMax(0), WithErrorHandler(func(r *http.Response, _ error, _ int) (*http.Response, error) {
			return r, handlerErr
		}))
		if !timeouts {
			c.Timeout, c.AttemptTimeout = 0, 0
		}

		resp, err := c.Get(srv.URL)
		if !errors.Is(err, handlerErr) || resp == nil {
			t.Fatalf("timeouts=%v: got resp=%v err=%v", timeouts, resp != nil, err)
		}

		n, rerr := io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if !errors.Is(rerr, ErrBodyTooLarge) || n > 1000 {
			t.Errorf("timeouts=%v: read %d bytes, err %v; want at most 1000 and ErrBodyTooLarge", timeouts, n, rerr)
		}
	}
}

func TestCircuitBreakerSweepReportsDroppedCircuits(t *testing.T) {
	var (
		mu      sync.Mutex
		changes []string
	)

	b, clk := newTestBreaker(WithFailureThreshold(1), WithStateChangeHook(func(host string, from, to CircuitState) {
		mu.Lock()
		defer mu.Unlock()

		if strings.HasPrefix(host, "http://open") {
			changes = append(changes, fmt.Sprintf("%s %v->%v", host, from, to))
		}
	}))
	fail := func(host string) {
		t.Helper()

		done, err := b.Allow(httptest.NewRequest(http.MethodGet, "http://"+host+"/", nil))
		if err != nil {
			t.Fatalf("%s refused: %v", host, err)
		}

		done(nil, errors.New("dial failed"))
	}
	fail("open.example")
	fail("open2.example")
	clk.advance(31 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	probe := httptest.NewRequest(http.MethodGet, "http://open2.example/", nil).WithContext(ctx)

	done, err := b.Allow(probe)
	if err != nil {
		t.Fatal(err)
	}

	cancel()
	done(nil, context.Canceled)

	for i := range 70 {
		fail(fmt.Sprintf("h%d.example", i))
	}

	clk.advance(2 * time.Hour)
	fail("trigger.example")

	if got := b.State("http://open.example"); got != CircuitClosed {
		t.Fatalf("State %v, want closed", got)
	}

	mu.Lock()
	defer mu.Unlock()

	want := []string{
		"http://open.example closed->open", "http://open2.example closed->open", "http://open2.example open->half-open",
	}
	if len(changes) != 5 || !slices.Equal(changes[:3], want) || !slices.Contains(changes[3:], "http://open.example open->closed") ||
		!slices.Contains(changes[3:], "http://open2.example half-open->closed") {
		t.Fatalf("hook saw %q", changes)
	}
}

func TestClearedGetBodyStopsRedirectReplay(t *testing.T) {
	var (
		targetBodies []string
		mu           sync.Mutex
		tries        atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
		case "/flaky":
			if tries.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}

			_, _ = w.Write(b)
		default:
			mu.Lock()

			targetBodies = append(targetBodies, string(b))
			mu.Unlock()
		}
	}))
	defer srv.Close()

	c := New(WithRetryWait(time.Millisecond, time.Millisecond))

	req, _ := NewRequest(http.MethodPost, srv.URL+"/redirect", "secret")
	req.GetBody = nil

	resp, err := c.DoRequest(req)
	if err != nil {
		t.Fatal(err)
	}

	resp.Body.Close()
	mu.Lock()
	got := slices.Clone(targetBodies)
	mu.Unlock()

	if resp.StatusCode != http.StatusTemporaryRedirect || len(got) != 0 {
		t.Fatalf("GetBody cleared: status %d, target received %q; want the 307 returned and nothing sent on", resp.StatusCode, got)
	}

	req, _ = NewRequest(http.MethodPost, srv.URL+"/redirect", "secret")

	resp, err = c.DoRequest(req)
	if err != nil {
		t.Fatal(err)
	}

	resp.Body.Close()
	mu.Lock()
	got = slices.Clone(targetBodies)
	mu.Unlock()

	if resp.StatusCode != http.StatusOK || len(got) != 1 || got[0] != "secret" {
		t.Fatalf("GetBody untouched: status %d, target received %q; want the 307 followed with the body", resp.StatusCode, got)
	}

	req, _ = NewRequest(http.MethodPut, srv.URL+"/flaky", "secret")
	req.GetBody = nil

	resp, err = c.DoRequest(req)
	if err != nil {
		t.Fatal(err)
	}

	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK || string(b) != "secret" || tries.Load() != 2 {
		t.Fatalf("GetBody cleared, retry after a 503: status %d, body %q after %d tries", resp.StatusCode, b, tries.Load())
	}
}

func TestBodyLimitKeepsErrorHandlerErrorIdentity(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "5000")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(make([]byte, 5000))
	}))
	defer srv.Close()

	sentinel := &sentinelError{}
	c := New(WithMaxResponseBodySize(1000), WithRetryMax(0), WithErrorHandler(func(r *http.Response, _ error, _ int) (*http.Response, error) {
		return r, sentinel
	}))

	resp, err := c.Get(srv.URL)
	if resp != nil {
		resp.Body.Close()
		t.Fatal("got a response whose Content-Length is over the limit")
	}

	if err != error(sentinel) {
		t.Fatalf("got %v (%T), want the handler's error unchanged", err, err)
	}

	c.ErrorHandler = PassthroughErrorHandler

	resp, err = c.Get(srv.URL)
	if resp != nil || !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("passthrough: got resp=%v err=%v, want ErrBodyTooLarge", resp != nil, err)
	}
}

type cancelledLimiter struct{}

func (cancelledLimiter) Wait(ctx context.Context, _ *http.Request) error { return ctx.Err() }

func (cancelledLimiter) Update(*http.Request, *http.Response) {}

type sentinelError struct{}

func (*sentinelError) Error() string { return "handler sentinel" }
