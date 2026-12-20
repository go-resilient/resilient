package resilient

import (
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStandardClientRetries(t *testing.T) {
	srv, hits := failThenOK(t, 1, http.StatusServiceUnavailable)
	resp, err := fastClient().StandardClient().Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, int32(2), hits.Load(), "requests")
}

func TestStandardClientResendsBody(t *testing.T) {
	testCases := []struct {
		name string
		body io.Reader
	}{
		{name: "with GetBody", body: strings.NewReader("x")},
		{name: "without GetBody", body: io.MultiReader(strings.NewReader("x"))},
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

				if n == 1 {
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			resp, err := fastClient(WithRetryNonIdempotent(true)).StandardClient().Post(srv.URL, "text/plain", tc.body)
			require.NoError(t, err)
			resp.Body.Close()
			mu.Lock()
			defer mu.Unlock()

			assert.Equal(t, []string{"x", "x"}, got, "server bodies")
		})
	}
}

func TestStandardClientSurfacesRetryError(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusInternalServerError)
	_, err := fastClient(WithRetryMax(1)).StandardClient().Get(srv.URL)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, 2, rerr.Attempts)
}

func TestRoundTripperNilClient(t *testing.T) {
	srv, _ := failThenOK(t, 0, 0)
	resp, err := (&http.Client{Transport: &RoundTripper{}}).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
}

func TestRoundTripperNeverReturnsResponseWithError(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusInternalServerError)
	sentinel := errors.New("handled")
	c := fastClient(WithRetryMax(0), WithErrorHandler(func(resp *http.Response, err error, _ int) (*http.Response, error) {
		return resp, sentinel
	}))
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	resp, err := (&RoundTripper{Client: c}).RoundTrip(req)
	require.ErrorIs(t, err, sentinel)

	if resp != nil {
		resp.Body.Close()
	}

	require.Nil(t, resp, "RoundTrip returned a response alongside an error")
}

func TestStandardClientUsesOuterCheckRedirect(t *testing.T) {
	srv, _ := redirectServer(t, 0)
	std := fastClient().StandardClient()

	var hops []string

	std.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		hops = append(hops, req.URL.Path)
		return nil
	}
	resp, err := std.Get(srv.URL + "/start")
	require.NoError(t, err)
	body := readAndClose(t, resp)
	require.True(t, strings.HasPrefix(body, "done"), "body = %q", body)
	assert.Equal(t, []string{"/mid", "/end"}, hops, "outer CheckRedirect hops")
}

func TestStandardClientCanStopAtRedirect(t *testing.T) {
	srv, hits := redirectServer(t, 0)
	std := fastClient().StandardClient()
	std.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := std.Get(srv.URL + "/start")
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, http.StatusFound, resp.StatusCode, "want the 302 without following it")
	require.Equal(t, "/mid", resp.Header.Get("Location"))
	require.Equal(t, int32(0), hits["/mid"].Load(), "/mid hits")
}

func TestStandardClientJarSeesIntermediateCookies(t *testing.T) {
	srv, _ := redirectServer(t, 0)
	std := fastClient().StandardClient()
	jar, _ := cookiejar.New(nil)
	std.Jar = jar
	resp, err := std.Get(srv.URL + "/start")
	require.NoError(t, err)
	assert.Equal(t, "done cookie=hop=mid", readAndClose(t, resp), "want the cookie from /mid sent to /end")

	u, _ := url.Parse(srv.URL)
	if got := jar.Cookies(u); assert.Len(t, got, 1, "jar") {
		assert.Equal(t, "mid", got[0].Value, "jar")
	}
}

func TestStandardClientRetriesEachHop(t *testing.T) {
	srv, hits := redirectServer(t, 1)
	resp, err := fastClient().StandardClient().Get(srv.URL + "/start")
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, int32(1), hits["/start"].Load(), "/start hits")
	require.Equal(t, int32(2), hits["/mid"].Load(), "/mid hits: only the failing hop is retried")
}

func TestStandardClientLeavesHTTPClientUnchanged(t *testing.T) {
	srv, _ := redirectServer(t, 0)
	hc := &http.Client{}
	c := fastClient(WithHTTPClient(hc))
	resp, err := c.StandardClient().Get(srv.URL + "/start")
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Same(t, hc, c.HTTPClient, "StandardClient replaced the Client's HTTPClient")
	require.Nil(t, hc.CheckRedirect, "StandardClient modified the Client's HTTPClient")
}

func TestClientDoStillFollowsRedirects(t *testing.T) {
	srv, _ := redirectServer(t, 0)
	c := fastClient()
	c.StandardClient()
	resp, err := c.Get(srv.URL + "/start")
	require.NoError(t, err)
	body := readAndClose(t, resp)
	require.True(t, strings.HasPrefix(body, "done"), "body = %q, want redirects followed", body)
}

func TestRoundTripErrorHandlerDrainBounded(t *testing.T) {
	url := stalledBodyServer(t, http.StatusTooManyRequests, "partial")
	c := fastClient(WithRetryMax(0), WithTimeout(0), WithAttemptTimeout(0),
		WithErrorHandler(func(resp *http.Response, err error, _ int) (*http.Response, error) {
			return resp, errors.New("handled")
		}))
	start := time.Now()
	done := make(chan error, 1)

	go func() {
		_, err := c.StandardClient().Get(url)
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "handled")
	case <-time.After(errorBodyReadTimeout + 2*time.Second):
		require.FailNow(t, "RoundTrip is still draining the stalled body")
	}

	assert.Less(t, time.Since(start), errorBodyReadTimeout+timingSlack)
}

func TestRoundTripErrorHandlerBuiltBodyDrainBounded(t *testing.T) {
	srv, _ := failThenOK(t, 5, http.StatusServiceUnavailable)
	b := &stallingBody{closed: make(chan struct{})}
	c := fastClient(WithRetryMax(0), WithTimeout(0), WithAttemptTimeout(0),
		WithErrorHandler(func(resp *http.Response, err error, _ int) (*http.Response, error) {
			if resp != nil {
				resp.Body.Close()
			}

			return &http.Response{StatusCode: http.StatusOK, Body: b, Header: http.Header{}}, errors.New("handled")
		}))
	start := time.Now()
	done := make(chan error, 1)

	go func() {
		_, err := c.StandardClient().Get(srv.URL)
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorContains(t, err, "handled")
	case <-time.After(errorBodyReadTimeout + 2*time.Second):
		b.Close()
		require.FailNow(t, "RoundTrip is still draining the ErrorHandler's body")
	}

	assert.Less(t, time.Since(start), errorBodyReadTimeout+timingSlack)
	assert.Equal(t, int32(1), b.closes.Load())
}

func TestRoundTripErrorHandler5xxConnectionRetired(t *testing.T) {
	url, conns := countingServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "down")
	})

	c := fastClient(WithRetryMax(0),
		WithErrorHandler(func(resp *http.Response, err error, _ int) (*http.Response, error) {
			return resp, errors.New("handled")
		}))
	for range 3 {
		_, err := c.StandardClient().Get(url)
		require.ErrorContains(t, err, "handled")
	}

	assert.Equal(t, int32(3), conns.Load(), "connections")
}

func readAndClose(t *testing.T, resp *http.Response) string {
	t.Helper()

	defer resp.Body.Close()

	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return string(b)
}

func redirectServer(t *testing.T, midFailures int32) (*httptest.Server, map[string]*atomic.Int32) {
	t.Helper()

	hits := map[string]*atomic.Int32{"/start": {}, "/mid": {}, "/end": {}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits[r.URL.Path].Add(1)
		switch r.URL.Path {
		case "/start":
			http.Redirect(w, r, "/mid", http.StatusFound)
		case "/mid":
			if n <= midFailures {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}

			http.SetCookie(w, &http.Cookie{Name: "hop", Value: "mid", Path: "/"})
			http.Redirect(w, r, "/end", http.StatusFound)
		case "/end":
			_, _ = io.WriteString(w, "done cookie="+r.Header.Get("Cookie"))
		}
	}))
	t.Cleanup(srv.Close)

	return srv, hits
}
