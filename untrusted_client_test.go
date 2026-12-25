package resilient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeResolver func(host string) ([]netip.Addr, error)

func (f fakeResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	return f(host)
}

func resolvesTo(addrs ...string) fakeResolver {
	return func(string) ([]netip.Addr, error) {
		parsed := make([]netip.Addr, len(addrs))
		for i, a := range addrs {
			parsed[i] = netip.MustParseAddr(a)
		}

		return parsed, nil
	}
}

func named(t *testing.T, raw string) string {
	t.Helper()

	u, err := url.Parse(raw)
	require.NoError(t, err)

	return "http://public.example:" + u.Port()
}

func dialTransport(t *testing.T, dial dialFunc) *http.Client {
	t.Helper()

	tr := &http.Transport{DialContext: dial}
	t.Cleanup(tr.CloseIdleConnections)

	return &http.Client{Transport: tr}
}

func TestSSRFTransportDial(t *testing.T) {
	srv, hits := hitServer(t)

	var dialed atomic.Pointer[string]

	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		dialed.Store(&address)
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}

	t.Run("uses the dial function, with a checked address", func(t *testing.T) {
		c := fastClient(WithHTTPClient(dialTransport(t, dial)), WithSSRFGuard(WithSSRFTransportDial(),
			WithSSRFResolver(resolvesTo("127.0.0.1")), WithSSRFAllow(loopback)))
		getOK(t, c.Get, named(t, srv.URL))
		assert.Equal(t, srv.Listener.Addr().String(), *dialed.Load())
	})

	t.Run("uses the legacy dial function", func(t *testing.T) {
		var used atomic.Bool

		hc := &http.Client{Transport: &http.Transport{Dial: func(network, address string) (net.Conn, error) { //nolint:staticcheck
			used.Store(true)
			return net.Dial(network, address)
		}}}
		getOK(t, fastClient(WithHTTPClient(hc), WithSSRFGuard(WithSSRFTransportDial(), WithSSRFAllow(loopback))).Get, srv.URL)
		assert.True(t, used.Load())
	})

	t.Run("works without a dial function", func(t *testing.T) {
		hc := &http.Client{Transport: &http.Transport{}}
		getOK(t, fastClient(WithHTTPClient(hc), WithSSRFGuard(WithSSRFTransportDial(), WithSSRFAllow(loopback))).Get, srv.URL)
	})

	t.Run("refuses before dialing", func(t *testing.T) {
		hits.Store(0)

		for name, opts := range map[string][]SSRFOption{
			"literal":             {WithSSRFTransportDial()},
			"any refused address": {WithSSRFTransportDial(), WithSSRFResolver(resolvesTo(publicIP, "127.0.0.1"))},
			"resolver alone":      {WithSSRFResolver(resolvesTo(publicIP, "127.0.0.1"))},
		} {
			target := named(t, srv.URL)
			if name == "literal" {
				target = srv.URL
			}

			c := fastClient(WithSSRFGuard(opts...), WithHTTPClient(dialTransport(t, func(context.Context, string, string) (net.Conn, error) {
				t.Errorf("%s: dialed", name)
				return nil, io.EOF
			})))
			_, err := c.Get(target)
			require.ErrorIs(t, err, ErrSSRFBlocked, name)
			require.ErrorIs(t, err, ErrRequestNotSent, name)
		}

		assert.Zero(t, hits.Load())
	})

	t.Run("checks where the connection went", func(t *testing.T) {
		hits.Store(0)

		c := fastClient(WithSSRFGuard(WithSSRFTransportDial()), WithHTTPClient(dialTransport(t, func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
		})))
		_, err := c.Get("http://" + publicIP)
		require.ErrorIs(t, err, ErrSSRFBlocked)
		assert.Zero(t, hits.Load())
	})

	t.Run("refuses a connection whose address is unknown", func(t *testing.T) {
		client, server := net.Pipe()

		defer server.Close()

		c := fastClient(WithSSRFGuard(WithSSRFTransportDial()), WithHTTPClient(dialTransport(t, func(context.Context, string, string) (net.Conn, error) {
			return client, nil
		})))
		_, err := c.Get("http://" + publicIP)
		require.ErrorIs(t, err, ErrSSRFBlocked)

		_, err = client.Write([]byte("x"))
		require.ErrorIs(t, err, io.ErrClosedPipe, "the refused connection was left open")
	})

	t.Run("neither a connection nor an error", func(t *testing.T) {
		c := fastClient(WithRetryMax(0), WithSSRFGuard(WithSSRFTransportDial(), WithSSRFResolver(resolvesTo(publicIP, "1.1.1.1"))),
			WithHTTPClient(dialTransport(t, func(context.Context, string, string) (net.Conn, error) { return nil, nil })))
		_, err := c.Get("http://public.example")
		require.ErrorContains(t, err, "neither a connection nor an error")
	})

	t.Run("no addresses", func(t *testing.T) {
		_, err := fastClient(WithRetryMax(0), WithSSRFGuard(WithSSRFResolver(resolvesTo()))).Get("http://public.example")

		var dnsErr *net.DNSError
		require.ErrorAs(t, err, &dnsErr)
		assert.True(t, dnsErr.IsNotFound)
	})
}

func TestSSRFTransportDialTriesTheNextAddress(t *testing.T) {
	srv, _ := hitServer(t)

	run := func(t *testing.T, first dialFunc) {
		t.Helper()

		dial := func(ctx context.Context, network, address string) (net.Conn, error) {
			if strings.HasPrefix(address, "127.0.0.2:") {
				return first(ctx, network, address)
			}

			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
		start := time.Now()

		getOK(t, fastClient(WithHTTPClient(dialTransport(t, dial)), WithSSRFGuard(WithSSRFTransportDial(), WithSSRFAllow(loopback),
			WithSSRFResolver(resolvesTo("127.0.0.2", "127.0.0.1")))).Get, named(t, srv.URL))
		assert.Less(t, time.Since(start), 5*time.Second)
	}

	t.Run("that stalls", func(t *testing.T) {
		cancelled := make(chan struct{})

		run(t, func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done()
			close(cancelled)

			return nil, ctx.Err()
		})
		<-cancelled
	})

	t.Run("that fails", func(t *testing.T) {
		run(t, func(context.Context, string, string) (net.Conn, error) { return nil, io.EOF })
	})

	t.Run("that connects late", func(t *testing.T) {
		client, server := net.Pipe()

		run(t, func(context.Context, string, string) (net.Conn, error) {
			time.Sleep(2 * ssrfDialDelay)
			return client, nil
		})
		require.NoError(t, server.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, err := server.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF, "the connection that lost was not closed")
	})
}

func TestSSRFTransportDialProxy(t *testing.T) {
	proxy, hits, _ := proxyServer(t)

	var dials atomic.Int32

	hc := dialTransport(t, func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, address)
	})
	hc.Transport.(*http.Transport).Proxy = http.ProxyURL(proxy)

	getOK(t, fastClient(WithHTTPClient(hc), WithSSRFGuard(WithSSRFTransportDial())).Get, "http://"+publicIP+"/")
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, int32(1), dials.Load(), "the proxy is reached with the dial function")
}

func TestSSRFKeepGuard(t *testing.T) {
	srv, _ := hitServer(t)
	host := netip.MustParsePrefix("127.0.0.1/32")
	denying := WithSSRFGuard(WithSSRFAllow(loopback), WithSSRFDeny(host))
	allowing := WithSSRFGuard(WithSSRFAllow(loopback))
	keeping := WithSSRFGuard(WithSSRFKeepGuard(), WithSSRFAllow(loopback))

	testCases := []struct {
		name    string
		client  *Client
		blocked bool
	}{
		{"replaced without it", fastClient(denying).Clone(allowing), false},
		{"first guard refuses", fastClient(denying).Clone(keeping), true},
		{"second guard refuses", fastClient(allowing).Clone(WithSSRFGuard(WithSSRFKeepGuard())), true},
		{"both allow", fastClient(allowing).Clone(keeping), false},
		{"kept twice", fastClient(denying).Clone(keeping).Clone(keeping), true},
		{"kept by a later clone", fastClient(denying).Clone(keeping).Clone(WithRetryMax(1)), true},
		{"no guard to keep", fastClient(keeping), false},
		{"both in New", fastClient(denying, keeping), true},
		{"on NewSSRFTransport", fastClient(WithHTTPClient(&http.Client{
			Transport: NewSSRFTransport(nil, WithSSRFAllow(loopback), WithSSRFDeny(host)),
		}), allowing), true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.blocked {
				getOK(t, tc.client.Get, srv.URL)
				return
			}

			_, err := tc.client.Get(srv.URL)
			require.ErrorIs(t, err, ErrSSRFBlocked)
		})
	}

	t.Run("no proxy carries over", func(t *testing.T) {
		proxy, hits, _ := proxyServer(t)
		c := fastClient(WithProxy(http.ProxyURL(proxy)), WithSSRFGuard(WithSSRFNoProxy(), WithSSRFAllow(loopback))).Clone(keeping)
		getOK(t, c.Get, srv.URL)
		assert.Zero(t, hits.Load())
	})

	t.Run("resolver and dial function carry over", func(t *testing.T) {
		var dials atomic.Int32

		hc := dialTransport(t, func(ctx context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		})
		c := fastClient(WithHTTPClient(hc), WithSSRFGuard(WithSSRFTransportDial(), WithSSRFResolver(resolvesTo("127.0.0.1")),
			WithSSRFAllow(loopback))).Clone(keeping)
		getOK(t, c.Get, named(t, srv.URL))
		assert.Equal(t, int32(1), dials.Load())
	})
}

func TestIsPublicAddr(t *testing.T) {
	for addr, public := range map[string]bool{
		publicIP: true, "::ffff:1.1.1.1": true, "64:ff9b::1.1.1.1": true, "2606:4700:4700::1111": true,
		"127.0.0.1": false, "::ffff:10.0.0.1": false, "64:ff9b::10.0.0.1": false, "fe80::1%eth0": false,
		"192.31.196.1": false, "192.52.193.1": false, "192.175.48.1": false, "2620:4f:8000::1": false,
	} {
		assert.Equal(t, public, IsPublicAddr(netip.MustParseAddr(addr)), addr)
	}

	assert.False(t, IsPublicAddr(netip.Addr{}))
}

func TestWithoutRedirects(t *testing.T) {
	var followed atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/next" {
			followed.Add(1)

			_, _ = io.WriteString(w, "ok")

			return
		}

		w.Header().Set(HeaderLocation, "/next")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "moved")
	}))
	t.Cleanup(srv.Close)

	c := fastClient(WithoutRedirects())

	for name, send := range map[string]func() (*http.Response, error){
		"Get":  func() (*http.Response, error) { return c.Get(srv.URL) },
		"Post": func() (*http.Response, error) { return c.Post(srv.URL, "text/plain", strings.NewReader("secret")) },
	} {
		resp, err := send()
		require.NoError(t, err, name)
		assert.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode, name)

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, "moved", string(body), name)
	}

	_, err := c.StandardClient().Get(srv.URL)
	require.ErrorIs(t, err, ErrRedirectBlocked)
	assert.Zero(t, followed.Load(), "the redirect was followed")

	getOK(t, fastClient(WithoutRedirects()).Clone(WithRedirectPolicy(nil)).Get, srv.URL)
	assert.Equal(t, int32(1), followed.Load())
}

func TestWithTLSClientConfig(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())

	cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}

	get := func(t *testing.T, c *Client) string {
		t.Helper()

		resp, err := c.Get(srv.URL)
		require.NoError(t, err)

		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return string(body)
	}

	assert.Equal(t, "HTTP/2.0", get(t, fastClient(WithTLSClientConfig(cfg))))

	guarded := fastClient(WithSSRFGuard(WithSSRFAllow(loopback)))
	_, err := guarded.Get(srv.URL)
	require.Error(t, err)
	assert.Equal(t, "HTTP/2.0", get(t, guarded.Clone(WithTLSClientConfig(cfg))))

	_, err = fastClient(WithSSRFGuard()).Clone(WithTLSClientConfig(cfg)).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked, "the guard was lost")

	_, err = fastClient(WithTLSClientConfig(cfg)).Clone(WithTLSClientConfig(nil)).Get(srv.URL)
	require.Error(t, err)
}

func TestClientErr(t *testing.T) {
	dial := func(context.Context, string, string) (net.Conn, error) { return nil, io.EOF }
	odd := &http.Client{Transport: RoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.EOF })}
	dialTLS := &http.Client{Transport: &http.Transport{DialTLSContext: dial}}

	require.NoError(t, New().Err())
	require.NoError(t, (&Client{}).Err())
	require.NoError(t, New(WithSSRFGuard(), WithETagCache(NewMemoryCache(1))).Err())

	for name, c := range map[string]*Client{
		"guard, round tripper": New(WithHTTPClient(odd), WithSSRFGuard()),
		"guard, DialTLS":       New(WithHTTPClient(dialTLS), WithSSRFGuard()),
		"beneath a cache":      New(WithHTTPClient(odd), WithSSRFGuard(), WithETagCache(NewMemoryCache(1))),
	} {
		require.ErrorIs(t, c.Err(), ErrSSRFBlocked, name)
		assert.Equal(t, SSRFProtected, c.SSRFProtection(), name)
	}

	require.ErrorContains(t, New(WithProxyURL("ftp://x")).Err(), "invalid proxy URL")

	for name, hc := range map[string]*http.Client{"round tripper": odd, "DialTLS": dialTLS} {
		c := New(WithHTTPClient(hc), WithTLSClientConfig(&tls.Config{}))
		require.ErrorContains(t, c.Err(), "TLS config", name)

		_, err := c.Get("https://" + publicIP)
		require.ErrorIs(t, err, c.Err(), name)
		require.Error(t, c.Clone().Err(), name)
		require.NoError(t, c.Clone(WithHTTPClient(&http.Client{})).Err(), name)
	}

	c := New(WithProxyURL("ftp://x"))
	require.ErrorContains(t, c.Clone(WithTLSClientConfig(nil)).Err(), "invalid proxy URL", "a TLS config doesn't mend the proxy")
}

func TestClientSSRFProtection(t *testing.T) {
	proxy := WithProxy(http.ProxyFromEnvironment)
	cache := WithETagCache(NewMemoryCache(1), WithCoalescing())

	for name, tc := range map[string]struct {
		client *Client
		want   SSRFProtection
	}{
		"none":                {New(), SSRFUnprotected},
		"zero":                {&Client{}, SSRFUnprotected},
		"cache":               {New(cache), SSRFUnprotected},
		"guard with a proxy":  {New(proxy, WithSSRFGuard()), SSRFProtectedDirect},
		"guard without proxy": {New(WithProxy(nil), WithSSRFGuard()), SSRFProtected},
		"no proxy":            {New(proxy, WithSSRFGuard(WithSSRFNoProxy())), SSRFProtected},
		"beneath the cache":   {New(cache, WithSSRFGuard(WithSSRFNoProxy())), SSRFProtected},
		"NewSSRFTransport": {New(WithHTTPClient(&http.Client{Transport: NewSSRFTransport(nil, WithSSRFNoProxy())})),
			SSRFProtected},
	} {
		assert.Equal(t, tc.want, tc.client.SSRFProtection(), name)
	}

	c := New(WithSSRFGuard(WithSSRFNoProxy()))
	c.HTTPClient = &http.Client{}
	assert.Equal(t, SSRFUnprotected, c.SSRFProtection(), "the guard was replaced")

	tr := &http.Transport{}
	assert.Same(t, tr, New(WithHTTPClient(&http.Client{Transport: tr}), cache).Transport())
}

func TestSSRFResolverError(t *testing.T) {
	boom := errors.New("boom")
	_, err := fastClient(WithRetryMax(0), WithSSRFGuard(WithSSRFResolver(fakeResolver(func(string) ([]netip.Addr, error) {
		return nil, boom
	})))).Get("http://public.example")
	require.ErrorIs(t, err, boom)
}

func TestSSRFRefusalIsNotRetriedByACustomPolicy(t *testing.T) {
	srv, _ := hitServer(t)

	var asked, attempts atomic.Int32

	_, err := fastClient(WithSSRFGuard(), WithRetryMax(3),
		WithAttemptHook(func(context.Context, AttemptInfo) { attempts.Add(1) }),
		WithCheckRetry(func(context.Context, *http.Response, error) (bool, error) {
			asked.Add(1)
			return true, nil
		})).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, asked.Load())
	assert.Equal(t, int32(1), attempts.Load())
}
