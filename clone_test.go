package resilient

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Unexported Client fields, by what Clone does with them. A field missing from these lists fails
// TestCloneCopiesEveryField.
var (
	cloneCarriedFields = []string{"etag", "ssrf", "proxy", "tls", "configErr", "tlsErr", "baseTransport", "installedTransport"}
	cloneResetFields   = []string{"chainMu", "chain", "offlineChain"}
)

func TestCloneCopiesEveryField(t *testing.T) {
	nop := func(next http.RoundTripper) http.RoundTripper { return next }
	orig := &Client{
		HTTPClient:   &http.Client{Timeout: time.Second},
		Logger:       slog.New(slog.DiscardHandler),
		RetryWaitMin: 1, RetryWaitMax: 2, RetryMax: 3,
		RequestLogHook:     func(*slog.Logger, *http.Request, int) {},
		ResponseLogHook:    func(*slog.Logger, *http.Response) {},
		CheckRetry:         DefaultRetryPolicy,
		Backoff:            DefaultBackoff,
		ErrorHandler:       PassthroughErrorHandler,
		PrepareRetry:       func(*http.Request) error { return nil },
		AttemptHook:        func(context.Context, AttemptInfo) {},
		RetryNonIdempotent: true, RetryRateLimited: true, RoundTripperLastResponse: true,
		RetryAfterMax: 4, Timeout: 5, AttemptTimeout: 6,
		RetryBudget:         NewRetryBudget(0.1, 1, time.Second),
		CircuitBreaker:      NewCircuitBreaker(),
		RateLimiter:         NewHeaderRateLimiter(),
		IdempotencyKeys:     &IdempotencyKeys{Methods: []string{http.MethodPost}},
		BaseURL:             "https://example.com/",
		Header:              http.Header{"A": {"b"}},
		SensitiveHeaders:    []string{"X-Secret"},
		RedirectPolicy:      func(*http.Request, []*http.Request) error { return nil },
		MaxResponseBodySize: 7,
		Middleware:          []Middleware{nop},
	}
	c := orig.Clone()
	ov, cv := reflect.ValueOf(orig).Elem(), reflect.ValueOf(c).Elem()

	known := append(append([]string{}, cloneCarriedFields...), cloneResetFields...)

	for i := range ov.NumField() {
		f := ov.Type().Field(i)
		if !f.IsExported() {
			assert.Contains(t, known, f.Name, "unexported field %s: add it to a list and to Clone", f.Name)
			continue
		}

		o, n := ov.Field(i), cv.Field(i)
		require.False(t, o.IsZero(), "set %s in this test", f.Name)

		switch f.Name {
		case "HTTPClient", "IdempotencyKeys":
			assert.NotSame(t, o.Interface(), n.Interface(), f.Name)
			assert.Equal(t, o.Elem().Interface(), n.Elem().Interface(), f.Name)
		case "Middleware":
			require.Equal(t, o.Len(), n.Len())
			assert.Equal(t, o.Index(0).Pointer(), n.Index(0).Pointer())
		default:
			if o.Kind() == reflect.Func {
				assert.Equal(t, o.Pointer(), n.Pointer(), f.Name)
			} else {
				assert.Equal(t, o.Interface(), n.Interface(), f.Name)
			}
		}
	}
}

func TestCloneDeepCopies(t *testing.T) {
	orig := fastClient(WithHeader("A", "1"), WithSensitiveHeaders("X-One"),
		WithIdempotencyKeys(IdempotencyKeys{Methods: []string{http.MethodPost}}))
	c := orig.Clone(WithHeader("B", "2"), WithSensitiveHeaders("X-Two"))
	c.Header.Set("A", "changed")
	c.IdempotencyKeys.Methods[0] = http.MethodPut

	assert.Equal(t, http.Header{"A": {"1"}}, orig.Header)
	assert.Equal(t, []string{"X-One"}, orig.SensitiveHeaders)
	assert.Equal(t, []string{http.MethodPost}, orig.IdempotencyKeys.Methods)
	assert.Equal(t, []string{"X-One", "X-Two"}, c.SensitiveHeaders)
}

func TestCloneAddsSSRFGuard(t *testing.T) {
	srv, _ := hitServer(t)
	orig := fastClient()
	hc := orig.HTTPClient
	c := orig.Clone(WithSSRFGuard())

	_, err := c.Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	getOK(t, orig.Get, srv.URL)
	assert.Same(t, hc, orig.HTTPClient)
}

func TestCloneOfCloneReinstalls(t *testing.T) {
	srv, _ := hitServer(t)
	c := fastClient().Clone(WithSSRFGuard(WithSSRFAllow(loopback)))
	getOK(t, c.Get, srv.URL)
	_, err := c.Clone(WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
}

func TestCloneCarriesConfigErr(t *testing.T) {
	srv, _ := hitServer(t)

	t.Run("invalid proxy URL", func(t *testing.T) {
		orig := fastClient(WithProxyURL("ftp://proxy"))
		_, err := orig.Clone(WithSSRFGuard(WithSSRFAllow(loopback))).Get(srv.URL)
		require.ErrorContains(t, err, "invalid proxy URL")
		_, err = orig.Clone().Get(srv.URL)
		require.ErrorContains(t, err, "invalid proxy URL")
		getOK(t, orig.Clone(WithProxy(nil)).Get, srv.URL)
	})

	t.Run("transport that can't take a proxy", func(t *testing.T) {
		orig := fastClient(WithHTTPClient(&http.Client{Transport: RoundTripFunc(nil)}), WithProxy(nil))
		_, err := orig.Clone().Get(srv.URL)
		require.ErrorContains(t, err, "can't set a proxy")
		getOK(t, orig.Clone(WithHTTPClient(&http.Client{Transport: &http.Transport{}})).Get, srv.URL)
	})
}

func TestCloneKeepsProxy(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	c := fastClient(WithProxy(http.ProxyURL(proxy))).Clone(WithSSRFGuard())

	getOK(t, c.Get, "http://"+publicIP+"/")
	_, err := c.Get("http://169.254.169.254/")
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Equal(t, int32(1), hits.Load(), "proxy hits")
}

func TestCloneGuardBeneathETagCache(t *testing.T) {
	var revalidated atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderETag, `"v1"`)

		if r.Header.Get(HeaderIfNoneMatch) == `"v1"` {
			revalidated.Add(1)
			w.WriteHeader(http.StatusNotModified)

			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	orig := fastClient(WithETagCache(NewMemoryCache(10)))
	getOK(t, orig.Get, srv.URL)

	c := orig.Clone(WithSSRFGuard(WithSSRFAllow(loopback)))
	getOK(t, c.Get, srv.URL)
	assert.Equal(t, int32(1), revalidated.Load(), "the clone didn't revalidate the original's entry")

	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	require.NoError(t, c.PurgeCache(req))

	_, err = orig.Clone(WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
}

func TestCloneWithoutChangesSharesTransport(t *testing.T) {
	orig := fastClient(WithSSRFGuard(), WithETagCache(NewMemoryCache(10)))
	assert.Same(t, orig.HTTPClient.Transport, orig.Clone(WithHeader("A", "b"), WithRetryMax(1)).HTTPClient.Transport)
	assert.NotSame(t, orig.HTTPClient.Transport, orig.Clone(WithLogger(slog.New(slog.DiscardHandler))).HTTPClient.Transport,
		"the cache logs with the Client's Logger, so a new one needs a new cache transport")
}

func TestCloneKeepsHTTPClientChangesAfterNew(t *testing.T) {
	orig := fastClient(WithProxy(nil))
	orig.HTTPClient.Timeout = 5 * time.Second

	assert.Equal(t, 5*time.Second, orig.Clone(WithSSRFGuard()).HTTPClient.Timeout)
}

func TestCloneKeepsTransportReplacedAfterNew(t *testing.T) {
	srv, _ := hitServer(t)

	var wrapped atomic.Int32

	orig := fastClient(WithSSRFGuard(WithSSRFAllow(loopback)))
	inner := orig.HTTPClient.Transport
	orig.HTTPClient.Transport = RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		wrapped.Add(1)
		return inner.RoundTrip(r)
	})

	getOK(t, orig.Clone().Get, srv.URL)
	getOK(t, orig.Clone(WithHeader("A", "b")).Get, srv.URL)
	assert.Equal(t, int32(2), wrapped.Load())

	_, err := orig.Clone(WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked, "a guard can't wrap the replacement, so every request must fail")
}

func TestCloneOfZeroValueClient(t *testing.T) {
	srv, _ := hitServer(t)

	assert.Nil(t, (&Client{}).Clone().HTTPClient)

	_, err := (&Client{}).Clone(WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)

	hc := &http.Client{Transport: &http.Transport{}}
	_, err = (&Client{HTTPClient: hc}).Clone(WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	getOK(t, hc.Get, srv.URL)
}

func TestCloneWithHTTPClientInstallsEverything(t *testing.T) {
	srv, _ := hitServer(t)
	hc := &http.Client{Transport: &http.Transport{}}
	c := fastClient(WithSSRFGuard()).Clone(WithHTTPClient(hc))

	_, err := c.Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	getOK(t, hc.Get, srv.URL)
}

func TestCloneAfterChainBuilt(t *testing.T) {
	srv, _ := hitServer(t)

	var origRuns, extraRuns atomic.Int32

	count := func(n *atomic.Int32) Middleware {
		return func(next http.RoundTripper) http.RoundTripper {
			return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
				n.Add(1)
				return next.RoundTrip(r)
			})
		}
	}
	orig := fastClient(WithMiddleware(count(&origRuns)))
	getOK(t, orig.Get, srv.URL)

	getOK(t, orig.Clone(WithMiddleware(count(&extraRuns))).Get, srv.URL)
	getOK(t, orig.Get, srv.URL)
	assert.Equal(t, int32(3), origRuns.Load())
	assert.Equal(t, int32(1), extraRuns.Load())
}

func TestCloneConcurrentWithDo(t *testing.T) {
	srv, _ := hitServer(t)
	orig := fastClient(WithSSRFGuard(WithSSRFAllow(loopback)), WithETagCache(NewMemoryCache(10)))

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				getOK(t, orig.Get, srv.URL)
				getOK(t, orig.Clone(WithHeader("A", "b")).Get, srv.URL)
			}
		})
	}

	wg.Wait()
}
