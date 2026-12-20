package resilient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoSendsJarCookiesPerAttempt(t *testing.T) {
	testCases := []struct {
		name            string
		setCookie       string
		failures        int
		expectedCookies []string
	}{
		{name: "once per attempt", failures: 2, expectedCookies: []string{"s=1", "s=1", "s=1"}},
		{name: "rotated cookie alone", setCookie: "s=2; Path=/", failures: 1, expectedCookies: []string{"s=1", "s=2"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newCookieServer(t)
			srv.setCookie = tc.setCookie
			srv.reset(tc.failures)
			c := fastClient(WithHTTPClient(&http.Client{Jar: jarWith(t, srv.URL)}))
			req, err := NewRequest(http.MethodGet, srv.URL, nil)
			require.NoError(t, err)
			doAndClose(t, c, req)

			cookies, _, _ := srv.seen()
			assert.Equal(t, tc.expectedCookies, cookies, "Cookie per attempt")
		})
	}
}

func TestDoDoesNotModifyReusedRequest(t *testing.T) {
	testCases := []struct {
		name    string
		options []Option
	}{
		{name: "plain", options: nil},
		{name: "WithTimeout", options: []Option{WithTimeout(time.Minute)}},
		{name: "WithAttemptTimeout", options: []Option{WithAttemptTimeout(time.Minute)}},
		{name: "WithETagCache", options: []Option{WithETagCache(NewMemoryCache(10))}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newCookieServer(t)
			c := fastClient(append([]Option{WithHTTPClient(&http.Client{Jar: jarWith(t, srv.URL)})}, tc.options...)...)
			req, err := NewRequest(http.MethodGet, srv.URL, nil)
			require.NoError(t, err)
			req.Header.Set("X-Caller", "v")
			before := req.Header.Clone()

			for i := range 5 {
				srv.reset(i % 2)
				doAndClose(t, c, req)

				cookies, _, _ := srv.seen()
				for _, ck := range cookies {
					require.Equal(t, "s=1", ck, "Cookie sent by call %d", i)
				}

				require.Equal(t, before, req.Header, "the caller's header after call %d", i)
			}
		})
	}
}

func TestPrepareRetryChangesOnlyThatAttempt(t *testing.T) {
	srv := newCookieServer(t)
	srv.reset(2)

	c := fastClient(WithPrepareRetry(func(r *http.Request) error {
		r.Header.Add("X-Try", "1")
		return nil
	}))
	req, err := NewRequest(http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	doAndClose(t, c, req)

	_, _, tries := srv.seen()
	assert.Equal(t, [][]string{nil, {"1"}, {"1"}}, tries, "X-Try per attempt: none, then one value on each retry")
	assert.Empty(t, req.Header.Values("X-Try"), "caller's request carries X-Try")
}

func TestETagRevalidatesOnRetryWithJar(t *testing.T) {
	srv := newCookieServer(t)
	srv.etag = `"v1"`
	c := fastClient(WithHTTPClient(&http.Client{Jar: jarWith(t, srv.URL)}), WithETagCache(NewMemoryCache(10)))
	srv.reset(0)
	prime, err := NewRequest(http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	doAndClose(t, c, prime)

	srv.reset(1)
	req, err := NewRequest(http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp := doAndClose(t, c, req)
	_, validators, _ := srv.seen()
	assert.Equal(t, []string{`"v1"`, `"v1"`}, validators, "If-None-Match per attempt")
	assert.True(t, FromCache(resp), "the retry's 304 was not served from the cache")
}

func TestDoClosesBodyOfRefusedAttempt(t *testing.T) {
	sentinel := errors.New("stop")

	testCases := []struct {
		name           string
		options        []Option
		expectedErr    error
		expectedOpened int32
	}{
		{
			name:           "PrepareRetry error",
			options:        []Option{WithPrepareRetry(func(*http.Request) error { return sentinel })},
			expectedErr:    sentinel,
			expectedOpened: 2,
		},
		{
			name:           "CircuitBreaker",
			options:        []Option{WithCircuitBreaker(refusingBreaker{})},
			expectedErr:    ErrCircuitOpen,
			expectedOpened: 1,
		},
		{
			name:           "RateLimiter",
			options:        []Option{WithRateLimiter(refusingLimiter{})},
			expectedErr:    ErrRateLimited,
			expectedOpened: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := failThenOK(t, 100, http.StatusServiceUnavailable)
			bodies := &countedBodies{data: "payload"}
			req, err := NewRequest(http.MethodPost, srv.URL, func() (io.Reader, error) { return bodies.open(), nil })
			require.NoError(t, err)
			_, err = fastClient(append([]Option{WithRetryNonIdempotent(true)}, tc.options...)...).DoRequest(req)
			require.ErrorIs(t, err, tc.expectedErr)

			opened, closed := bodies.waitClosed()
			assert.Equal(t, tc.expectedOpened, opened, "readers opened")
			assert.Equal(t, tc.expectedOpened, closed, "readers closed")
		})
	}
}

func TestDoAbortsWhenBodyFuncFailsOnRetry(t *testing.T) {
	srv, hits := failThenOK(t, 100, http.StatusServiceUnavailable)
	gone := errors.New("file gone")

	var calls atomic.Int32

	req, err := NewRequest(http.MethodPut, srv.URL, func() (io.Reader, error) {
		if calls.Add(1) > 1 {
			return nil, gone
		}

		return strings.NewReader("payload"), nil
	})
	require.NoError(t, err)
	_, err = fastClient().DoRequest(req)
	require.ErrorIs(t, err, gone)
	require.ErrorContains(t, err, "client: rewinding request body")
	assert.Equal(t, int32(1), hits.Load(), "requests the server saw")
}

type cookieServer struct {
	*httptest.Server
	mu                  sync.Mutex
	fails, n            int
	setCookie, etag     string
	cookies, validators []string
	tries               [][]string
}

func (s *cookieServer) reset(fails int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.n, s.fails = 0, fails
	s.cookies, s.validators, s.tries = nil, nil, nil
}

func (s *cookieServer) seen() (cookies, validators []string, tries [][]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.cookies), slices.Clone(s.validators), slices.Clone(s.tries)
}

type refusingBreaker struct{}

func (refusingBreaker) Allow(*http.Request) (func(*http.Response, error), error) {
	return nil, ErrCircuitOpen
}

type refusingLimiter struct{}

func (refusingLimiter) Update(*http.Request, *http.Response) {}

func (refusingLimiter) Wait(context.Context, *http.Request) error { return ErrRateLimited }

func doAndClose(t *testing.T, c *Client, req *Request) *http.Response {
	t.Helper()

	resp, err := c.DoRequest(req)
	require.NoError(t, err, "Do")

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	return resp
}

func jarWith(t *testing.T, rawURL string) *cookiejar.Jar {
	t.Helper()

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	jar.SetCookies(u, []*http.Cookie{{Name: "s", Value: "1"}})

	return jar
}

func newCookieServer(t *testing.T) *cookieServer {
	t.Helper()

	s := &cookieServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.n++
		s.cookies = append(s.cookies, r.Header.Get("Cookie"))
		s.validators = append(s.validators, r.Header.Get("If-None-Match"))
		s.tries = append(s.tries, r.Header.Values("X-Try"))
		n, fails, setCookie, etag := s.n, s.fails, s.setCookie, s.etag
		s.mu.Unlock()

		if n <= fails {
			if setCookie != "" {
				w.Header().Add("Set-Cookie", setCookie)
			}

			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		if etag != "" {
			w.Header().Set("ETag", etag)

			if r.Header.Get("If-None-Match") == etag {
				w.WriteHeader(http.StatusNotModified)
				return
			}
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(s.Close)

	return s
}
