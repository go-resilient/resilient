package resilient

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoRetriesUntilSuccess(t *testing.T) {
	srv, hits := failThenOK(t, 2, http.StatusServiceUnavailable)
	resp, err := fastClient().Get(srv.URL)
	require.NoError(t, err)

	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, "ok", string(body))
	assert.Equal(t, int32(3), hits.Load(), "server requests")
}

func TestDoGivesUp(t *testing.T) {
	srv, hits := failThenOK(t, 100, http.StatusInternalServerError)
	resp, err := fastClient(WithRetryMax(2)).Get(srv.URL)
	require.Nil(t, resp)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	assert.Equal(t, 3, rerr.Attempts)
	assert.Equal(t, 500, rerr.StatusCode)
	assert.Equal(t, "GET", rerr.Method)
	assert.ErrorContains(t, err, "giving up after 3 attempt(s)")
	assert.Equal(t, int32(3), hits.Load(), "server requests")
}

func TestDoGivesUpWithPropagatedError(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusInternalServerError)
	_, err := fastClient(WithRetryMax(1), WithCheckRetry(ErrorPropagatedRetryPolicy)).Get(srv.URL)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	require.ErrorContains(t, rerr.Err, "unexpected HTTP status 500")
}

func TestRetryErrorUnwrap(t *testing.T) {
	inner := errors.New("boom")
	err := &RetryError{Method: "GET", URL: "http://x", Attempts: 2, Err: inner}
	assert.ErrorIs(t, err, inner)
	assert.EqualError(t, err, "GET http://x giving up after 2 attempt(s): boom")
}

func TestDoErrorHandler(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusBadGateway)
	sentinel := errors.New("handled")

	var gotTries int

	c := fastClient(WithRetryMax(2), WithErrorHandler(func(resp *http.Response, err error, numTries int) (*http.Response, error) {
		gotTries = numTries
		return resp, sentinel
	}))
	resp, err := c.Get(srv.URL)
	require.ErrorIs(t, err, sentinel)
	require.NotNil(t, resp)
	require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	resp.Body.Close()
	assert.Equal(t, 3, gotTries, "numTries")
}

func TestDoResendsBodyOnEveryAttempt(t *testing.T) {
	const payload = "payload"

	testCases := []struct {
		name     string
		makeBody func() any
	}{
		{name: "[]byte", makeBody: func() any { return []byte(payload) }},
		{name: "string", makeBody: func() any { return payload }},
		{name: "*bytes.Buffer", makeBody: func() any { return bytes.NewBufferString(payload) }},
		{name: "*strings.Reader", makeBody: func() any { return strings.NewReader(payload) }},
		{
			name:     "func",
			makeBody: func() any { return func() (io.Reader, error) { return strings.NewReader(payload), nil } },
		},
		{name: "io.Reader", makeBody: func() any { return io.MultiReader(strings.NewReader(payload)) }},
		{
			name:     "ReadSeekCloser",
			makeBody: func() any { return &closeTrackingReadSeeker{Reader: strings.NewReader(payload)} },
		},
		{name: "ReadSeeker without ReadAt", makeBody: func() any { return &seekOnly{rs: strings.NewReader(payload)} }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu  sync.Mutex
				got []string
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)

				mu.Lock()

				got = append(got, string(b))
				n := len(got)
				mu.Unlock()

				if n < 3 {
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			body := tc.makeBody()
			req, err := NewRequest(http.MethodPost, srv.URL, body)
			require.NoError(t, err)
			resp, err := fastClient(WithRetryNonIdempotent(true)).DoRequest(req)
			require.NoError(t, err)
			resp.Body.Close()

			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, []string{payload, payload, payload}, got, "server bodies")

			if c, ok := body.(*closeTrackingReadSeeker); ok {
				assert.False(t, c.closed.Load(), "library closed a caller-owned body")
			}
		})
	}
}

func TestDoContextCanceledDuringBackoff(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusServiceUnavailable)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)

	req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	start := time.Now()
	_, err := New(WithRetryWait(time.Hour, time.Hour), WithTimeout(0)).DoRequest(req)
	require.ErrorIs(t, err, context.Canceled)
	assert.LessOrEqual(t, time.Since(start), 5*time.Second, "Do took too long after cancel")
}

func TestDoDoesNotRetryNonRetryableStatus(t *testing.T) {
	testCases := []struct {
		name   string
		status int
	}{
		{name: "501 Not Implemented", status: http.StatusNotImplemented},
		{name: "400 Bad Request", status: http.StatusBadRequest},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, hits := failThenOK(t, 100, tc.status)
			resp, err := fastClient().Get(srv.URL)
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, tc.status, resp.StatusCode)
			assert.Equal(t, int32(1), hits.Load(), "server requests")
		})
	}
}

func TestDoDoesNotRetryBadScheme(t *testing.T) {
	var attempts atomic.Int32

	_, err := fastClient(countingHook(&attempts)).Get("ftp://example.com")

	var rerr *RetryError

	require.ErrorContains(t, err, "unsupported protocol scheme")
	require.NotErrorAs(t, err, &rerr)
	assert.Equal(t, int32(1), attempts.Load(), "attempts")
}

func TestDoDoesNotRetryUntrustedCertificate(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)

	srv.StartTLS()
	defer srv.Close()

	var attempts atomic.Int32

	_, err := fastClient(countingHook(&attempts)).Get(srv.URL)

	var certErr *tls.CertificateVerificationError
	require.ErrorAs(t, err, &certErr)
	assert.Equal(t, int32(1), attempts.Load(), "attempts")
}

func TestDoHooks(t *testing.T) {
	srv, _ := failThenOK(t, 2, http.StatusInternalServerError)

	var (
		reqAttempts         []int
		responses, prepares int
	)

	c := fastClient(
		WithRequestLogHook(func(l *slog.Logger, _ *http.Request, attempt int) {
			assert.NotNil(t, l, "hook got nil logger")

			reqAttempts = append(reqAttempts, attempt)
		}),
		WithResponseLogHook(func(*slog.Logger, *http.Response) { responses++ }),
		WithPrepareRetry(func(*http.Request) error { prepares++; return nil }),
	)
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, []int{0, 1, 2}, reqAttempts)
	assert.Equal(t, 3, responses)
	assert.Equal(t, 2, prepares)
}

func TestDoPrepareRetryErrorAborts(t *testing.T) {
	srv, hits := failThenOK(t, 100, http.StatusInternalServerError)
	sentinel := errors.New("no more")
	_, err := fastClient(WithPrepareRetry(func(*http.Request) error { return sentinel })).Get(srv.URL)
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, int32(1), hits.Load(), "server requests")
}

func TestZeroValueClient(t *testing.T) {
	srv, _ := failThenOK(t, 0, 0)
	resp, err := (&Client{}).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, 200, resp.StatusCode)
}

func TestPostAndPostForm(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_, _ = io.WriteString(w, r.Header.Get("Content-Type")+"|"+string(b))
	}))
	defer srv.Close()

	c := fastClient()

	resp, err := c.Post(srv.URL, "text/plain", strings.NewReader("hi"))
	require.NoError(t, err)

	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, "text/plain|hi", string(b), "Post echo")

	resp, err = c.PostForm(srv.URL, map[string][]string{"a": {"1"}})
	require.NoError(t, err)

	b, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, "application/x-www-form-urlencoded|a=1", string(b), "PostForm echo")
}

func TestClientWithETagCache(t *testing.T) {
	o := &etagOrigin{etag: `"v1"`, body: "hello"}
	url := newOrigin(t, o)

	c := fastClient(WithETagCache(NewMemoryCache(10)))
	for i, expectedCached := range []bool{false, true} {
		resp, err := c.Get(url)
		require.NoError(t, err)

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.Equal(t, "hello", string(body), "request %d", i)
		require.Equal(t, expectedCached, FromCache(resp), "request %d: FromCache", i)
	}
}

func TestClientRetriesFailedRevalidation(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)

		w.Header().Set("ETag", `"v1"`)

		switch {
		case n == 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.Header.Get("If-None-Match") == `"v1"`:
			w.WriteHeader(http.StatusNotModified)
		default:
			_, _ = io.WriteString(w, "hello")
		}
	}))
	defer srv.Close()

	c := fastClient(WithETagCache(NewMemoryCache(10)))

	for range 2 {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err)

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}

	resp, err := c.Get(srv.URL)
	require.NoError(t, err)

	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, "hello", string(body))
	require.True(t, FromCache(resp), "want a cache hit")
	require.Equal(t, int32(4), hits.Load(), "server requests")
}

func TestWithETagCacheDoesNotMutateCallerClient(t *testing.T) {
	hc := &http.Client{Timeout: time.Minute}
	c := New(WithETagCache(NewMemoryCache(1)), WithHTTPClient(hc))
	require.Equal(t, nil, hc.Transport, "caller's http.Client was mutated")
	require.NotSame(t, hc, c.HTTPClient, "expected a copy of the caller's client")
	require.Equal(t, time.Minute, c.HTTPClient.Timeout, "expected the copy to keep the caller's settings")
	require.IsType(t, &cacheTransport{}, c.HTTPClient.Transport)
}

func TestWithETagCacheUsesClientLogger(t *testing.T) {
	url := newOrigin(t, &etagOrigin{etag: `"v1"`, body: "hello"})

	var buf safeBuffer

	c := fastClient(WithLogger(slog.New(slog.NewTextHandler(&buf, nil))), WithETagCache(failingCache{}))
	resp, err := c.Get(url)
	require.NoError(t, err)

	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Contains(t, buf.String(), "etag cache get failed")
}

func TestDoNonRetryableErrorDoesNotReturnResponse(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusBadRequest)
	sentinel := errors.New("bad request")
	c := fastClient(WithCheckRetry(func(ctx context.Context, resp *http.Response, err error) (bool, error) {
		if resp != nil && resp.StatusCode == http.StatusBadRequest {
			return false, sentinel
		}

		return DefaultRetryPolicy(ctx, resp, err)
	}))
	resp, err := c.Get(srv.URL)
	require.ErrorIs(t, err, sentinel)

	if resp != nil {
		resp.Body.Close()
	}

	require.Nil(t, resp, "Do returned a response alongside an error; its body would leak")
}

func TestDoRetriesOnlyIdempotentRequestsByDefault(t *testing.T) {
	testCases := []struct {
		name           string
		method         string
		header         string
		options        []Option
		expectedHits   int32
		expectedStatus int
	}{
		{name: "GET", method: http.MethodGet, expectedHits: 2, expectedStatus: http.StatusOK},
		{name: "PUT", method: http.MethodPut, expectedHits: 2, expectedStatus: http.StatusOK},
		{name: "DELETE", method: http.MethodDelete, expectedHits: 2, expectedStatus: http.StatusOK},
		{name: "POST", method: http.MethodPost, expectedHits: 1, expectedStatus: http.StatusServiceUnavailable},
		{name: "PATCH", method: http.MethodPatch, expectedHits: 1, expectedStatus: http.StatusServiceUnavailable},
		{
			name:           "POST with Idempotency-Key",
			method:         http.MethodPost,
			header:         "Idempotency-Key",
			expectedHits:   2,
			expectedStatus: http.StatusOK,
		},
		{
			name:           "POST with X-Idempotency-Key",
			method:         http.MethodPost,
			header:         "X-Idempotency-Key",
			expectedHits:   2,
			expectedStatus: http.StatusOK,
		},
		{
			name:           "POST with opt-in",
			method:         http.MethodPost,
			options:        []Option{WithRetryNonIdempotent(true)},
			expectedHits:   2,
			expectedStatus: http.StatusOK,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, hits := failThenOK(t, 1, http.StatusServiceUnavailable)

			req, _ := NewRequest(tc.method, srv.URL, "body")
			if tc.header != "" {
				req.Header.Set(tc.header, "abc123")
			}

			resp, err := fastClient(tc.options...).DoRequest(req)
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, tc.expectedHits, hits.Load(), "server requests")
			assert.Equal(t, tc.expectedStatus, resp.StatusCode)
		})
	}
}

func TestZeroValueClientDoesNotRetryPost(t *testing.T) {
	srv, hits := failThenOK(t, 100, http.StatusInternalServerError)
	c := &Client{RetryMax: 3}
	resp, err := c.Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, int32(1), hits.Load(), "server requests")
}

func TestETagCacheDoesNotReplayStaleCookies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "new", Path: "/"})
			return
		}

		w.Header().Set("ETag", `"v1"`)
		w.WriteHeader(http.StatusNotModified)
	}))
	defer srv.Close()

	jar, _ := cookiejar.New(nil)
	urlKey := WithCacheKeyFunc(func(r *http.Request) string { return r.URL.String() })
	cache := NewMemoryCache(10)
	seedEntry(t, cache, srv.URL+"/", srv.URL+"/", &CachedResponse{
		ETag: `"v1"`, StatusCode: http.StatusOK, Body: []byte("hello"),
		Header: http.Header{"Set-Cookie": {"session=old; Path=/"}},
	})
	c := fastClient(WithHTTPClient(&http.Client{Jar: jar}), WithETagCache(cache, urlKey))

	var last *http.Response

	for _, path := range []string{"/login", "/"} {
		resp, err := c.Get(srv.URL + path)
		require.NoError(t, err)

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		last = resp
	}

	require.True(t, FromCache(last), "test setup: third request should be a cache hit")

	u, _ := url.Parse(srv.URL)
	got := jar.Cookies(u)
	require.Len(t, got, 1, "jar cookies")
	require.Equal(t, "new", got[0].Value, "cache hit must not replay Set-Cookie")
}

func TestETagCacheJarSeesSetCookieOn304(t *testing.T) {
	var (
		mu       sync.Mutex
		issued   int
		sessions int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if c, err := r.Cookie("session"); err != nil || c.Value != "s"+strconv.Itoa(issued) {
			sessions++
		}

		issued++
		value := "s" + strconv.Itoa(issued)
		mu.Unlock()
		http.SetCookie(w, &http.Cookie{Name: "session", Value: value, Path: "/"})
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	jar, _ := cookiejar.New(nil)
	urlKey := WithCacheKeyFunc(func(r *http.Request) string { return r.URL.String() })
	cache := NewMemoryCache(10)
	seedEntry(t, cache, srv.URL, srv.URL, &CachedResponse{
		ETag: `"v1"`, StatusCode: http.StatusOK, Body: []byte("hello"),
	})

	c := fastClient(WithHTTPClient(&http.Client{Jar: jar}), WithETagCache(cache, urlKey))
	for i := range 5 {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err)

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if i > 0 {
			require.True(t, FromCache(resp), "request %d: test setup: want a cache hit after a 304", i+1)
		}
	}

	u, _ := url.Parse(srv.URL)
	if got := jar.Cookies(u); assert.Len(t, got, 1, "jar cookies") {
		assert.Equal(t, "s5", got[0].Value, "want the session from the last 304")
	}

	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, 1, sessions, "the jar must follow each rotation")
}

func TestDoLogsRetriedAttemptsAsWarnings(t *testing.T) {
	testCases := []struct {
		name           string
		target         func(t *testing.T) string
		options        []Option
		expectedWarns  int
		expectedErrors int
	}{
		{
			name: "recovered request",
			target: func(t *testing.T) string {
				srv, _ := failThenOK(t, 2, http.StatusServiceUnavailable)
				return srv.URL
			},
			expectedWarns:  2,
			expectedErrors: 0,
		},
		{
			name: "exhausted retries",
			target: func(t *testing.T) string {
				srv, _ := failThenOK(t, 100, http.StatusServiceUnavailable)
				return srv.URL
			},
			options:        []Option{WithRetryMax(2)},
			expectedWarns:  2,
			expectedErrors: 1,
		},
		{
			name:           "non-retryable error",
			target:         func(*testing.T) string { return "ftp://example.com" },
			expectedWarns:  0,
			expectedErrors: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			warns, errs := logLevels(t, tc.target(t), tc.options...)
			assert.Equal(t, tc.expectedWarns, warns, "WARN lines")
			assert.Equal(t, tc.expectedErrors, errs, "ERROR lines")
		})
	}
}

func TestDoCancelDuringBackoffReportsProgress(t *testing.T) {
	testCases := []struct {
		name            string
		policy          CheckRetry
		expectedMessage string
	}{
		{name: "status only", policy: DefaultRetryPolicy},
		{name: "with last error", policy: ErrorPropagatedRetryPolicy, expectedMessage: "unexpected HTTP status 503"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := failThenOK(t, 100, http.StatusServiceUnavailable)
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(50*time.Millisecond, cancel)

			req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

			_, err := New(WithRetryWait(time.Hour, time.Hour), WithCheckRetry(tc.policy), WithTimeout(0)).DoRequest(req)
			require.ErrorIs(t, err, context.Canceled)

			var rerr *RetryError
			require.ErrorAs(t, err, &rerr)
			require.Equal(t, 1, rerr.Attempts)
			require.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode)

			if tc.expectedMessage == "" {
				assert.NotContains(t, err.Error(), "last error")
			} else {
				assert.ErrorContains(t, err, tc.expectedMessage)
			}
		})
	}
}

func TestDoCancelDuringLaterAttemptReportsProgress(t *testing.T) {
	var hits atomic.Int32

	secondArrived := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		close(secondArrived)
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())

	go func() { <-secondArrived; cancel() }()

	req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	_, err := fastClient().DoRequest(req)

	var rerr *RetryError

	require.ErrorIs(t, err, context.Canceled)
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 2, rerr.Attempts)
	require.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode, "last status")
}

func TestDoCancelDuringFirstAttemptIsPlainContextError(t *testing.T) {
	arrived := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(arrived)
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())

	go func() { <-arrived; cancel() }()

	req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	_, err := fastClient().DoRequest(req)

	var rerr *RetryError

	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorAs(t, err, &rerr, "want a plain context.Canceled error")
}

func TestDoGivesUpWhenRetryAfterExceedsLimit(t *testing.T) {
	testCases := []struct {
		name               string
		client             *Client
		retryAfterHeader   string
		expectedRetryAfter time.Duration
	}{
		{
			name:               "New default",
			client:             fastClient(),
			retryAfterHeader:   "3600",
			expectedRetryAfter: 3600 * time.Second,
		},
		{
			name:               "zero-value Client",
			client:             &Client{RetryMax: 3},
			retryAfterHeader:   "3600",
			expectedRetryAfter: 3600 * time.Second,
		},
		{
			name:               "configured",
			client:             fastClient(WithRetryAfterMax(time.Second)),
			retryAfterHeader:   "2",
			expectedRetryAfter: 2 * time.Second,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, hits := retryAfterServer(t, tc.retryAfterHeader, 0)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

			start := time.Now()
			_, err := tc.client.DoRequest(req)

			assert.LessOrEqual(t, time.Since(start), time.Second, "want Do to give up without waiting")

			var rerr *RetryError

			require.ErrorIs(t, err, ErrRetryAfterTooLong)
			require.ErrorAs(t, err, &rerr)
			assert.Equal(t, 1, rerr.Attempts)
			assert.Equal(t, http.StatusTooManyRequests, rerr.StatusCode)
			assert.Equal(t, int32(1), hits.Load(), "server requests")
			assert.Equal(t, tc.expectedRetryAfter, rerr.RetryAfter)
		})
	}
}

func TestDoHonorsRetryAfterWhenUnlimited(t *testing.T) {
	srv, hits := retryAfterServer(t, "1", 1)
	start := time.Now()
	resp, err := fastClient(WithRetryAfterMax(-1)).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()

	elapsed := time.Since(start)

	require.Equal(t, 200, resp.StatusCode)
	require.Equal(t, int32(2), hits.Load(), "server requests")
	require.GreaterOrEqual(t, elapsed, time.Second, "want Do to wait the 1s Retry-After")
}

func TestRetryErrorReportsRetryAfter(t *testing.T) {
	srv, _ := retryAfterServer(t, "30", 0)
	_, err := fastClient(WithRetryMax(0)).Get(srv.URL)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 30*time.Second, rerr.RetryAfter)
	require.NotErrorIs(t, err, ErrRetryAfterTooLong, "want the error from simply running out of retries")
}

func TestWithETagCacheNilDisablesCaching(t *testing.T) {
	testCases := []struct {
		name    string
		options []Option
	}{
		{name: "nil", options: []Option{WithETagCache(nil)}},
		{name: "nil overrides earlier", options: []Option{WithETagCache(NewMemoryCache(10)), WithETagCache(nil)}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			o := &etagOrigin{etag: `"v1"`, body: "hello"}
			url := newOrigin(t, o)
			c := fastClient(tc.options...)
			_, ok := c.HTTPClient.Transport.(*cacheTransport)
			require.False(t, ok, "cache transport installed for a nil cache")

			for range 2 {
				resp, err := c.Get(url)
				require.NoError(t, err)

				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
			}

			assert.Empty(t, o.seen()[1], "second request sent If-None-Match with caching disabled")
		})
	}
}

func TestWithETagCacheTypedNilMemoryCache(t *testing.T) {
	url := newOrigin(t, &etagOrigin{etag: `"v1"`, body: "hello"})

	var m *MemoryCache

	c := fastClient(WithETagCache(m))
	for range 2 {
		resp, err := c.Get(url)
		require.NoError(t, err)

		body, _ := io.ReadAll(resp.Body)
		require.Equal(t, "hello", string(body))
		resp.Body.Close()
	}
}

func TestClientTimeoutBoundsAllAttempts(t *testing.T) {
	srv, hits := failThenOK(t, 1000, http.StatusServiceUnavailable)
	c := New(WithRetryMax(10), constantBackoff(100*time.Millisecond), WithTimeout(250*time.Millisecond))

	start := time.Now()
	_, err := c.Get(srv.URL)

	assert.LessOrEqual(t, time.Since(start), 600*time.Millisecond, "want Do bounded by the 250ms Timeout")

	var rerr *RetryError

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorAs(t, err, &rerr)
	require.GreaterOrEqual(t, rerr.Attempts, 2)
	assert.LessOrEqual(t, hits.Load(), int32(4), "Timeout should have stopped retries")
}

func TestClientTimeoutCoversBodyRead(t *testing.T) {
	resp, err := fastClient(WithTimeout(200 * time.Millisecond)).Get(slowBodyServer(t, time.Second).URL)
	require.NoError(t, err, "headers arrived in time")

	defer resp.Body.Close()

	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, context.DeadlineExceeded, "want the body read cut off by Timeout")
}

func TestClientTimeoutAllowsBodyReadWithinLimit(t *testing.T) {
	resp, err := fastClient(WithTimeout(2 * time.Second)).Get(slowBodyServer(t, 100*time.Millisecond).URL)
	require.NoError(t, err)
	require.Equal(t, "slow body", readAndClose(t, resp))
}

func TestAttemptTimeoutRetriesHungAttempt(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			<-r.Context().Done()
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	start := time.Now()
	resp, err := fastClient(WithAttemptTimeout(100 * time.Millisecond)).DoRequest(req)
	require.NoError(t, err)
	require.Equal(t, "ok", readAndClose(t, resp))
	require.Equal(t, int32(2), hits.Load(), "server requests")
	assert.LessOrEqual(t, time.Since(start), time.Second, "want the hung attempt abandoned after ~100ms")
}

func TestAttemptTimeoutExhaustsRetries(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)

	_, err := fastClient(WithRetryMax(2), WithAttemptTimeout(50*time.Millisecond)).DoRequest(req)

	var rerr *RetryError

	require.ErrorIs(t, err, ErrAttemptTimeout)
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 3, rerr.Attempts)
}

func TestAttemptTimeoutDoesNotLimitBodyRead(t *testing.T) {
	resp, err := fastClient(WithAttemptTimeout(100 * time.Millisecond)).Get(slowBodyServer(t, 300*time.Millisecond).URL)
	require.NoError(t, err)
	require.Equal(t, "slow body", readAndClose(t, resp), "AttemptTimeout must stop once headers arrive")
}

func TestClientRetryBudgetDeniesRetry(t *testing.T) {
	srv, hits := failThenOK(t, 100, http.StatusServiceUnavailable)
	budget := &countingBudget{}
	_, err := fastClient(WithRetryBudget(budget)).Get(srv.URL)

	var rerr *RetryError

	require.ErrorIs(t, err, ErrRetryBudgetExhausted)
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 1, rerr.Attempts)
	require.Equal(t, 503, rerr.StatusCode)
	assert.Equal(t, int32(1), hits.Load(), "server requests")
	assert.Equal(t, int32(1), budget.requests.Load(), "Request calls")
	assert.Equal(t, int32(1), budget.retries.Load(), "TryRetry calls")
}

func TestClientRetryBudgetAllowsRetries(t *testing.T) {
	srv, hits := failThenOK(t, 2, http.StatusServiceUnavailable)
	budget := &countingBudget{allow: true}
	resp, err := fastClient(WithRetryBudget(budget)).Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.Equal(t, int32(3), hits.Load(), "server requests")
	assert.Equal(t, int32(1), budget.requests.Load(), "Request calls")
	assert.Equal(t, int32(2), budget.retries.Load(), "TryRetry calls")
}

func TestClientRetryBudgetExhaustionCallsErrorHandler(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusServiceUnavailable)

	var gotErr error

	c := fastClient(WithRetryBudget(NewRetryBudget(0, 0, time.Minute)), WithErrorHandler(func(resp *http.Response, err error, _ int) (*http.Response, error) {
		gotErr = err

		if resp != nil {
			resp.Body.Close()
		}

		return nil, err
	}))
	_, _ = c.Get(srv.URL)

	require.ErrorIs(t, gotErr, ErrRetryBudgetExhausted, "error passed to ErrorHandler")
}

func TestClientCircuitBreakerOpensAndRecovers(t *testing.T) {
	var (
		healthy atomic.Bool
		hits    atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		if !healthy.Load() {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	clk := newFakeClock()
	cb := NewCircuitBreaker(WithFailureThreshold(2))
	cb.now = clk.now
	c := fastClient(WithCircuitBreaker(cb))

	_, err := c.Get(srv.URL)

	var rerr *RetryError

	require.ErrorIs(t, err, ErrCircuitOpen)
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 2, rerr.Attempts)
	require.Equal(t, 500, rerr.StatusCode)
	require.Equal(t, int32(2), hits.Load(), "server requests")

	_, err = c.Get(srv.URL)
	require.ErrorIs(t, err, ErrCircuitOpen, "open circuit")
	require.NotErrorAs(t, err, &rerr, "open circuit: want plain ErrCircuitOpen")
	require.Equal(t, int32(2), hits.Load(), "open circuit: want no request sent")

	healthy.Store(true)
	clk.advance(30 * time.Second)

	resp, err := c.Get(srv.URL)
	require.NoError(t, err, "probe")
	readAndClose(t, resp)
	require.Equal(t, CircuitClosed, cb.State(hostKey(resp.Request.URL)), "circuit not closed after a successful probe")
}

func TestClientBreakerCountsAttemptTimeouts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	c := fastClient(WithAttemptTimeout(50*time.Millisecond), WithCircuitBreaker(NewCircuitBreaker(WithFailureThreshold(1))))
	_, err := c.Get(srv.URL)

	var rerr *RetryError

	require.ErrorIs(t, err, ErrCircuitOpen, "want the timed-out attempt to open the circuit")
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 1, rerr.Attempts)
}

func TestClientRateLimiterWaitsForReset(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "1")
	}))
	defer srv.Close()

	c := fastClient(WithRateLimiter(NewHeaderRateLimiter()))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)

	start := time.Now()
	resp, err = c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond, "want the second request to wait ~1s for the reset")
	require.Equal(t, int32(2), hits.Load(), "server requests")
}

func TestClientRateLimiterFailsFast(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "120")
	}))
	defer srv.Close()

	c := fastClient(WithRateLimiter(NewHeaderRateLimiter()))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)

	_, err = c.Get(srv.URL)

	var rerr *RetryError

	require.ErrorIs(t, err, ErrRateLimited)
	require.NotErrorAs(t, err, &rerr, "want plain ErrRateLimited")
	require.Equal(t, int32(1), hits.Load(), "want no request sent")
}

func TestClientRateLimiterWaitRespectsTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "30")
	}))
	defer srv.Close()

	c := fastClient(WithRateLimiter(NewHeaderRateLimiter(WithMaxWait(-1))), WithTimeout(200*time.Millisecond))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)

	start := time.Now()
	_, err = c.Get(srv.URL)
	require.ErrorIs(t, err, context.DeadlineExceeded, "want DeadlineExceeded from the 200ms Timeout")
	require.LessOrEqual(t, time.Since(start), time.Second)
}

func TestClientResilienceOptionsNilDisable(t *testing.T) {
	c := New(WithRetryBudget(nil), WithCircuitBreaker(nil), WithRateLimiter(nil))
	require.Equal(t, nil, c.RetryBudget)
	require.Equal(t, nil, c.CircuitBreaker)
	require.Equal(t, nil, c.RateLimiter)
}

func TestClientRateLimiterUsesRedirectTargetHost(t *testing.T) {
	var targetHits atomic.Int32

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "120")
	}))
	defer target.Close()

	origin := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	defer origin.Close()

	c := fastClient(WithRateLimiter(NewHeaderRateLimiter()))
	resp, err := c.Get(origin.URL)
	require.NoError(t, err)
	readAndClose(t, resp)

	_, err = c.Get(target.URL)
	require.ErrorIs(t, err, ErrRateLimited, "direct request to the redirect target: its quota was stored under the origin")
	require.Equal(t, int32(1), targetHits.Load(), "target requests")

	resp, err = c.Get(origin.URL + "/again")
	require.NoError(t, err, "origin itself was rate limited by the target's headers")
	readAndClose(t, resp)
}

func TestPassthroughErrorHandlerReturnsLastResponse(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "busy")
	}))
	defer srv.Close()

	resp, err := fastClient(WithRetryMax(1), WithErrorHandler(PassthroughErrorHandler)).Get(srv.URL)
	require.NoError(t, err, "want the last response")
	body := readAndClose(t, resp)
	require.Equal(t, 503, resp.StatusCode)
	require.Equal(t, "busy", body)
	require.Equal(t, int32(2), hits.Load(), "server requests")
}

func TestPassthroughErrorHandlerTransportError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()

	resp, err := fastClient(WithRetryMax(1), WithErrorHandler(PassthroughErrorHandler)).Get(url)

	var rerr *RetryError

	require.Nil(t, resp)
	require.Error(t, err)
	require.NotErrorAs(t, err, &rerr, "want the raw transport error")
}

func TestClientRetryAfterDoesNotBlockQuotaWindow(t *testing.T) {
	var hits atomic.Int32

	reset := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(int(5000-n)))
		w.Header().Set("X-RateLimit-Reset", reset)

		if n == 2 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	c := fastClient(WithRetryMax(1), WithRateLimiter(NewHeaderRateLimiter()))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)

	start := time.Now()
	resp, err = c.Get(srv.URL)
	require.NoError(t, err, "after a 503 with Retry-After: 1 (the pause took over the 1h window)")
	readAndClose(t, resp)
	require.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond, "want the second Get to wait ~1s")
	require.Equal(t, int32(3), hits.Load(), "server requests")
}

func TestClientBreakerRefusalDoesNotSpendRateLimit(t *testing.T) {
	qs := newQuotaServer(100)

	srv := httptest.NewServer(qs)
	defer srv.Close()

	clk := newFakeClock()
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	cb.now = clk.now
	c := fastClient(WithRateLimiter(NewHeaderRateLimiter()), WithCircuitBreaker(cb))

	resp, err := c.Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	qs.healthy.Store(false)

	_, err = c.Get(srv.URL)
	require.ErrorIs(t, err, ErrCircuitOpen, "outage: want the 500 to open the circuit")

	var open, limited int

	for range 150 {
		_, err := c.Get(srv.URL)
		switch {
		case errors.Is(err, ErrCircuitOpen):
			open++
		case errors.Is(err, ErrRateLimited):
			limited++
		default:
			require.Failf(t, "unexpected error while open", "err = %v", err)
		}
	}

	require.Equal(t, 150, open, "ErrCircuitOpen while open")
	require.Equal(t, 0, limited, "ErrRateLimited while open: refused requests spent rate-limit units")

	qs.healthy.Store(true)
	clk.advance(31 * time.Second)

	resp, err = c.Get(srv.URL)
	require.NoError(t, err, "half-open probe")
	readAndClose(t, resp)
	require.Equal(t, int32(3), qs.hits.Load(), "want the probe to reach the server")
	require.Equal(t, CircuitClosed, cb.State(hostKey(resp.Request.URL)), "want the probe to close the circuit")
}

func TestClientLimiterRefusalReleasesProbe(t *testing.T) {
	var healthy atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			w.Header().Set("RateLimit-Remaining", "0")
			w.Header().Set("RateLimit-Reset", "60")
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	clk := newFakeClock()
	cb := NewCircuitBreaker(WithFailureThreshold(1))
	cb.now = clk.now
	rl := NewHeaderRateLimiter(WithMaxWait(0))
	rl.now = clk.now
	c := fastClient(WithRetryMax(0), WithRateLimiter(rl), WithCircuitBreaker(cb))

	_, err := c.Get(srv.URL)
	require.Error(t, err, "first Get: want the 500 to fail")
	clk.advance(31 * time.Second)

	_, err = c.Get(srv.URL)
	require.ErrorIs(t, err, ErrRateLimited, "half-open, limiter exhausted")
	require.NotErrorIs(t, err, ErrCircuitOpen, "half-open, limiter exhausted")
	healthy.Store(true)
	clk.advance(30 * time.Second)

	resp, err := c.Get(srv.URL)
	require.NoError(t, err, "probe after the limiter reset (a probe slot leaked on the limiter refusal)")
	readAndClose(t, resp)
	require.Equal(t, CircuitClosed, cb.State(hostKey(resp.Request.URL)), "want closed after the probe")
}

func TestDrainBodyBoundedClosesOnce(t *testing.T) {
	for _, limit := range []time.Duration{50 * time.Millisecond, 0} {
		t.Run(fmt.Sprintf("deadline=%v", limit), func(t *testing.T) {
			ctx, want := context.Background(), errorBodyReadTimeout

			if limit > 0 {
				var cancel context.CancelFunc

				ctx, cancel = context.WithTimeout(ctx, limit)
				defer cancel()

				want = limit
			}

			b := &stallingBody{closed: make(chan struct{})}
			done := make(chan struct{})
			start := time.Now()

			go func() {
				defer close(done)

				drainBodyBounded(ctx, b)
			}()

			select {
			case <-done:
			case <-time.After(want + 2*time.Second):
				b.Close()
				require.FailNow(t, "the drain is still reading the stalled body")
			}

			assert.Less(t, time.Since(start), want+timingSlack)
			assert.Equal(t, int32(1), b.closes.Load())
		})
	}
}

type closeTrackingReadSeeker struct {
	*strings.Reader
	closed atomic.Bool
}

func (c *closeTrackingReadSeeker) Close() error {
	c.closed.Store(true)
	return nil
}

type countingBudget struct {
	requests, retries atomic.Int32
	allow             bool
}

func (b *countingBudget) Request() { b.requests.Add(1) }

func (b *countingBudget) TryRetry() bool {
	b.retries.Add(1)
	return b.allow
}

type quotaServer struct {
	mu        sync.Mutex
	remaining int
	reset     string
	healthy   atomic.Bool
	hits      atomic.Int32
}

func (q *quotaServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q.hits.Add(1)
	q.mu.Lock()
	if q.remaining > 0 {
		q.remaining--
	}

	rem := q.remaining
	q.mu.Unlock()
	w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(rem))
	w.Header().Set("X-RateLimit-Reset", q.reset)

	if !q.healthy.Load() {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	_, _ = io.WriteString(w, "ok")
}

func constantBackoff(d time.Duration) Option {
	return WithBackoff(func(time.Duration, time.Duration, int, *http.Response) time.Duration { return d })
}

func countingHook(n *atomic.Int32) Option {
	return WithRequestLogHook(func(*slog.Logger, *http.Request, int) { n.Add(1) })
}

func failThenOK(t *testing.T, n int32, failStatus int) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) <= n {
			w.WriteHeader(failStatus)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}

func fastClient(opts ...Option) *Client {
	return New(append([]Option{WithRetryWait(time.Millisecond, 5*time.Millisecond)}, opts...)...)
}

func logLevels(t *testing.T, url string, opts ...Option) (warns, errs int) {
	t.Helper()

	var buf bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&buf, nil))

	c := fastClient(append([]Option{WithLogger(logger), WithCheckRetry(ErrorPropagatedRetryPolicy)}, opts...)...)
	if resp, err := c.Get(url); err == nil {
		resp.Body.Close()
	}

	out := buf.String()

	return strings.Count(out, "level=WARN"), strings.Count(out, "level=ERROR")
}

func newQuotaServer(units int) *quotaServer {
	q := &quotaServer{remaining: units, reset: strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)}
	q.healthy.Store(true)

	return q
}

func retryAfterServer(t *testing.T, retryAfter string, okAfter int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n := hits.Add(1); okAfter == 0 || n <= okAfter {
			w.Header().Set("Retry-After", retryAfter)
			w.WriteHeader(http.StatusTooManyRequests)

			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}

func slowBodyServer(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		select {
		case <-time.After(delay):
			_, _ = io.WriteString(w, "slow body")
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)

	return srv
}

type stallingBody struct {
	closed chan struct{}
	once   sync.Once
	closes atomic.Int32
}

func (b *stallingBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, net.ErrClosed
}

func (b *stallingBody) Close() error {
	b.closes.Add(1)
	b.once.Do(func() { close(b.closed) })

	return nil
}
