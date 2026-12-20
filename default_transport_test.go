package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewWithReplacedDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	calls := stubDefaultTransport(t)

	c := New()
	tr := assertNetHTTPDefaults(t, c.HTTPClient.Transport)
	t.Cleanup(tr.CloseIdleConnections)
	assert.NotSame(t, tr, New().HTTPClient.Transport, "two New() calls share one transport, want each Client to own its pool")

	getOK(t, c.Get, srv.URL)
	assert.Equal(t, int32(0), calls.Load(), "replaced DefaultTransport calls")
	assert.Equal(t, int32(1), hits.Load(), "server hits")
}

func TestNewWithHTTPClientAndReplacedDefaultTransport(t *testing.T) {
	stubDefaultTransport(t)

	custom := &http.Client{}
	c := New(WithHTTPClient(custom))
	require.Same(t, custom, c.HTTPClient, "want the client passed to WithHTTPClient")
}

func TestZeroValueClientWithReplacedDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	resetSharedHTTPClient(t)

	orig := http.DefaultTransport
	calls := stubDefaultTransport(t)

	getOK(t, (&Client{}).Get, srv.URL)
	assertNetHTTPDefaults(t, sharedHTTPClient().Transport)

	http.DefaultTransport = orig

	getOK(t, (&Client{}).Get, srv.URL)

	assert.Equal(t, int32(0), calls.Load(), "replaced DefaultTransport calls")
	assert.Equal(t, int32(2), hits.Load(), "server hits")
}

func TestRoundTripperAsDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	swapDefaultTransport(t, &RoundTripper{})

	getOK(t, http.Get, srv.URL)
	getOK(t, http.Get, srv.URL)
	assert.Equal(t, int32(2), hits.Load(), "server hits")
}

func TestNewClonesCustomDefaultTransport(t *testing.T) {
	installed := &http.Transport{MaxIdleConnsPerHost: 7}
	swapDefaultTransport(t, installed)

	rt := New().HTTPClient.Transport
	require.IsType(t, (*http.Transport)(nil), rt)
	tr := rt.(*http.Transport)
	assert.NotSame(t, installed, tr, "New() reused http.DefaultTransport, want a clone")
	assert.Equal(t, 7, tr.MaxIdleConnsPerHost, "MaxIdleConnsPerHost, want it cloned from DefaultTransport")
}

func TestNewDefaultTransportMatchesNetHTTP(t *testing.T) {
	want, ok := netHTTPDefaultTransport.(*http.Transport)
	if !ok {
		t.Skipf("net/http DefaultTransport is %T at init", netHTTPDefaultTransport)
	}

	got := newDefaultTransport()
	require.NotSame(t, want, got, "newDefaultTransport returned net/http's DefaultTransport itself")
	assert.Equal(t, want.Proxy == nil, got.Proxy == nil, "Proxy nil-ness")
	assert.Equal(t, want.DialContext == nil, got.DialContext == nil, "DialContext nil-ness")

	type knobs struct {
		h2                                 bool
		idle, idlePerHost, perHost         int
		idleT, tlsT, contT, respHdrT       time.Duration
		disableKeepAlives, disableCompress bool
	}

	k := func(t *http.Transport) knobs {
		return knobs{t.ForceAttemptHTTP2, t.MaxIdleConns, t.MaxIdleConnsPerHost, t.MaxConnsPerHost,
			t.IdleConnTimeout, t.TLSHandshakeTimeout, t.ExpectContinueTimeout, t.ResponseHeaderTimeout,
			t.DisableKeepAlives, t.DisableCompression}
	}
	assert.Equal(t, k(want), k(got), "newDefaultTransport settings vs net/http DefaultTransport")
}

func TestWrappedRoundTripperAsDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	wrap := &spanTransport{next: &RoundTripper{}}
	swapDefaultTransport(t, wrap)

	getOK(t, http.Get, srv.URL)
	getOK(t, http.Get, srv.URL)
	assert.Equal(t, int32(2), hits.Load(), "server hits")
	assert.Equal(t, int32(2), wrap.spans.Load(), "wrapper requests (one per http.Get, no recursion)")
}

func TestETagCacheWithReplacedDefaultTransport(t *testing.T) {
	var hits, revalidations atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			revalidations.Add(1)
			w.WriteHeader(http.StatusNotModified)

			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	calls := stubDefaultTransport(t)

	c := New(WithETagCache(NewMemoryCache(16)))
	getOK(t, c.Get, srv.URL)
	getOK(t, c.Get, srv.URL)
	assert.Equal(t, int32(0), calls.Load(), "replaced DefaultTransport calls")
	assert.Equal(t, int32(2), hits.Load(), "server hits (a GET and a revalidation)")
	assert.Equal(t, int32(1), revalidations.Load(), "revalidations (second GET sent If-None-Match)")
}

func TestWithDefaultClientUsesReplacedDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	calls := stubDefaultTransport(t)

	resp, err := New(WithHTTPClient(http.DefaultClient)).Get(srv.URL)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusTeapot, resp.StatusCode, "want 418 from the replaced DefaultTransport")
	assert.Equal(t, int32(1), calls.Load(), "replaced DefaultTransport calls")
	assert.Equal(t, int32(0), hits.Load(), "server hits (the mock answered)")
}

func TestNewWithNilDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	resetSharedHTTPClient(t)
	swapDefaultTransport(t, nil)

	c := New()
	assertNetHTTPDefaults(t, c.HTTPClient.Transport)
	getOK(t, c.Get, srv.URL)
	getOK(t, (&Client{}).Get, srv.URL)
	assert.Equal(t, int32(2), hits.Load(), "server hits")
}

func TestNewWithTypedNilDefaultTransport(t *testing.T) {
	srv, hits := hitServer(t)
	swapDefaultTransport(t, (*http.Transport)(nil))

	c := New()
	assertNetHTTPDefaults(t, c.HTTPClient.Transport)
	getOK(t, c.Get, srv.URL)
	assert.Equal(t, int32(1), hits.Load(), "server hits")
}

type spanTransport struct {
	next  http.RoundTripper
	spans atomic.Int32
}

func (s *spanTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	s.spans.Add(1)
	return s.next.RoundTrip(r)
}

func assertNetHTTPDefaults(t *testing.T, rt http.RoundTripper) *http.Transport {
	t.Helper()
	require.IsType(t, (*http.Transport)(nil), rt)
	tr := rt.(*http.Transport)
	require.NotNil(t, tr, "transport is a nil *http.Transport")
	assert.NotNil(t, tr.Proxy, "Proxy is nil, want http.ProxyFromEnvironment")
	assert.NotNil(t, tr.DialContext, "DialContext is nil")
	assert.True(t, tr.ForceAttemptHTTP2, "ForceAttemptHTTP2")
	assert.Equal(t, 100, tr.MaxIdleConns, "MaxIdleConns")
	assert.Equal(t, 90*time.Second, tr.IdleConnTimeout, "IdleConnTimeout")
	assert.Equal(t, 10*time.Second, tr.TLSHandshakeTimeout, "TLSHandshakeTimeout")
	assert.Equal(t, time.Second, tr.ExpectContinueTimeout, "ExpectContinueTimeout")

	return tr
}

func getOK(t *testing.T, get func(string) (*http.Response, error), url string) {
	t.Helper()

	resp, err := get(url)
	require.NoError(t, err, "GET %s", url)

	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	require.Equal(t, http.StatusOK, resp.StatusCode, "GET %s, want 200 from the real server", url)
	require.Equal(t, "ok", string(body), "GET %s, want \"ok\" from the real server", url)
}

func hitServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	return srv, &hits
}

func resetSharedHTTPClient(t *testing.T) {
	t.Helper()

	old := sharedHTTPClient
	sharedHTTPClient = sync.OnceValue(newHTTPClient)

	t.Cleanup(func() { sharedHTTPClient = old })
}

func stubDefaultTransport(t *testing.T) *atomic.Int32 {
	t.Helper()

	var calls atomic.Int32

	swapDefaultTransport(t, RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)

		return &http.Response{
			StatusCode: http.StatusTeapot,
			Status:     "418 I'm a teapot",
			Proto:      "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
			Header:  http.Header{},
			Body:    http.NoBody,
			Request: r,
		}, nil
	}))

	return &calls
}

func swapDefaultTransport(t *testing.T, rt http.RoundTripper) {
	t.Helper()

	old := http.DefaultTransport
	http.DefaultTransport = rt

	t.Cleanup(func() { http.DefaultTransport = old })
}
