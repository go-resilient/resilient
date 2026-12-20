package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewSSRFTransportGuardsAPlainClient(t *testing.T) {
	srv, hits := hitServer(t)
	base := &http.Transport{}
	t.Cleanup(base.CloseIdleConnections)

	_, err := (&http.Client{Transport: NewSSRFTransport(base)}).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, hits.Load(), "server hits")

	getOK(t, (&http.Client{Transport: NewSSRFTransport(base, WithSSRFAllow(loopback))}).Get, srv.URL)
	assert.Nil(t, base.DialContext, "the given transport was modified")
}

func TestNewSSRFTransportNilMeansDefaultTransport(t *testing.T) {
	srv, _ := hitServer(t)
	_, err := (&http.Client{Transport: NewSSRFTransport(nil)}).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	getOK(t, (&http.Client{Transport: NewSSRFTransport(nil, WithSSRFAllow(loopback))}).Get, srv.URL)
}

func TestNewSSRFTransportRefusesTransportsItCannotGuard(t *testing.T) {
	var used atomic.Int32

	rt := RoundTripFunc(func(*http.Request) (*http.Response, error) {
		used.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
	_, err := (&http.Client{Transport: NewSSRFTransport(rt)}).Get("http://" + publicIP)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, used.Load())
}

func TestSSRFNoProxyIgnoresProxies(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	srv, _ := hitServer(t)

	for name, c := range map[string]*Client{
		"transport's": fastClient(WithSSRFGuard(WithSSRFNoProxy(), WithSSRFAllow(loopback)),
			WithHTTPClient(&http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}})),
		"WithProxy": fastClient(WithSSRFGuard(WithSSRFNoProxy(), WithSSRFAllow(loopback)), WithProxy(http.ProxyURL(proxy))),
	} {
		t.Run(name, func(t *testing.T) {
			getOK(t, c.Get, srv.URL)
		})
	}

	_, err := fastClient(WithSSRFGuard(WithSSRFNoProxy()), WithProxy(http.ProxyURL(proxy))).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, hits.Load(), "proxy hits")
}

// TestSSRFRefusesIANANonGlobalBlocks checks the first and last address of every block the IANA IPv4 and IPv6
// Special-Purpose Address Registries (as of 2026) mark not globally reachable, and of the multicast space.
func TestSSRFRefusesIANANonGlobalBlocks(t *testing.T) {
	blocks := []string{
		// IPv4 Special-Purpose Address Registry.
		"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.0.0/24", "192.0.0.0/29", "192.0.0.8/32", "192.0.0.170/32", "192.0.0.171/32", "192.0.2.0/24",
		"192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "255.255.255.255/32",
		// IPv4 multicast.
		"224.0.0.0/4",
		// IPv6 Special-Purpose Address Registry.
		"::1/128", "::/128", "::ffff:0:0/96", "64:ff9b:1::/48", "100::/64", "100:0:0:1::/64", "2001::/23",
		"2001:2::/48", "2001:db8::/32", "3fff::/20", "5f00::/16", "fc00::/7", "fe80::/10",
		// IPv6 multicast.
		"ff00::/8",
	}
	g := &ssrfGuard{}

	for _, b := range blocks {
		p := netip.MustParsePrefix(b)
		for _, addr := range []netip.Addr{p.Addr(), lastAddr(p)} {
			require.ErrorIs(t, g.check(addr), ErrSSRFBlocked, "%s in %s", addr, b)
		}
	}
}

func lastAddr(p netip.Prefix) netip.Addr {
	b := p.Masked().Addr().AsSlice()
	for i := p.Bits(); i < len(b)*8; i++ {
		b[i/8] |= 0x80 >> (i % 8)
	}

	a, _ := netip.AddrFromSlice(b)

	return a
}

func TestNewSSRFTransportNilWithReplacedDefaultTransport(t *testing.T) {
	srv, _ := hitServer(t)
	swapDefaultTransport(t, RoundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("the replaced DefaultTransport was used")
		return nil, io.EOF
	}))
	getOK(t, (&http.Client{Transport: NewSSRFTransport(nil, WithSSRFAllow(loopback))}).Get, srv.URL)
}

func TestNewSSRFTransportTypedNil(t *testing.T) {
	_, err := (&http.Client{Transport: NewSSRFTransport((*http.Transport)(nil))}).Get("http://" + publicIP)
	require.ErrorIs(t, err, ErrSSRFBlocked)
}

func TestNewSSRFTransportBlocksRedirectsOfAPlainClient(t *testing.T) {
	srv := httptest.NewServer(http.RedirectHandler("http://169.254.169.254/", http.StatusFound))
	t.Cleanup(srv.Close)

	_, err := (&http.Client{Transport: NewSSRFTransport(nil, WithSSRFAllow(loopback))}).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
}

func TestNewSSRFTransportBeneathCacheTransport(t *testing.T) {
	srv, hits := hitServer(t)
	rt := NewCacheTransport(NewSSRFTransport(nil), NewMemoryCache(10))
	_, err := (&http.Client{Transport: rt}).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, hits.Load())
}

func TestSSRFNoProxyNeverAsksTheProxyFunc(t *testing.T) {
	srv, _ := hitServer(t)

	var asked atomic.Int32

	proxy := func(*http.Request) (*url.URL, error) {
		asked.Add(1)
		return url.Parse("http://192.0.2.1:1")
	}
	getOK(t, fastClient(WithProxy(proxy), WithSSRFGuard(WithSSRFNoProxy(), WithSSRFAllow(loopback))).Get, srv.URL)
	getOK(t, (&http.Client{Transport: NewSSRFTransport(&http.Transport{Proxy: proxy}, WithSSRFNoProxy(),
		WithSSRFAllow(loopback))}).Get, srv.URL)
	assert.Zero(t, asked.Load(), "proxy func calls")
}

func TestRefuseAllTransportIsComparable(t *testing.T) {
	rt := NewSSRFTransport(RoundTripFunc(nil))
	assert.True(t, reflect.TypeOf(rt).Comparable())
}
