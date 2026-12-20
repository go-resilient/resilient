package resilient

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSSRFGuardBlocksFirstRequest(t *testing.T) {
	srv, hits := hitServer(t)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	for _, host := range []string{"127.0.0.1", "localhost", "[::ffff:127.0.0.1]"} {
		t.Run(host, func(t *testing.T) {
			_, err := fastClient(WithSSRFGuard()).Get("http://" + net.JoinHostPort(strings.Trim(host, "[]"), port))
			require.ErrorIs(t, err, ErrSSRFBlocked)
			require.ErrorIs(t, err, ErrRequestNotSent)

			var rerr *RetryError
			assert.NotErrorAs(t, err, &rerr, "a blocked address must not be retried")
		})
	}

	assert.Zero(t, hits.Load(), "server hits")
}

func TestSSRFGuardIsOptIn(t *testing.T) {
	srv, _ := hitServer(t)
	getOK(t, fastClient().Get, srv.URL)
}

func TestSSRFGuardBlocksRedirects(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				http.Redirect(w, r, "http://169.254.169.254/latest/meta-data", http.StatusFound)
			}))
			t.Cleanup(srv.Close)

			resp, err := p.get(fastClient(WithSSRFGuard(WithSSRFAllow(loopback))), newReq(t, srv.URL))
			if resp != nil {
				resp.Body.Close()
			}

			require.ErrorIs(t, err, ErrSSRFBlocked)

			if p.name != "StandardClient" {
				assert.NotErrorIs(t, err, ErrRequestNotSent, "the first hop was sent")
			}

			assert.Equal(t, int32(1), hits.Load(), "the redirecting server is asked once")
		})
	}
}

func TestSSRFGuardAllowAndDeny(t *testing.T) {
	srv, _ := hitServer(t)
	host := netip.MustParsePrefix("127.0.0.1/32")

	testCases := []struct {
		name    string
		opts    []SSRFOption
		blocked bool
	}{
		{"allowed", []SSRFOption{WithSSRFAllow(loopback)}, false},
		{"allowed elsewhere", []SSRFOption{WithSSRFAllow(netip.MustParsePrefix("10.0.0.0/8"))}, true},
		{"deny wins", []SSRFOption{WithSSRFAllow(loopback), WithSSRFDeny(host)}, true},
		{"deny wins in any order", []SSRFOption{WithSSRFDeny(host), WithSSRFAllow(loopback)}, true},
		{"mapped prefix", []SSRFOption{WithSSRFAllow(netip.MustParsePrefix("::ffff:127.0.0.0/104"))}, false},
		{"mapped deny", []SSRFOption{WithSSRFAllow(loopback), WithSSRFDeny(netip.MustParsePrefix("::ffff:127.0.0.0/104"))}, true},
		{"invalid deny fails closed", []SSRFOption{WithSSRFAllow(loopback), WithSSRFDeny(netip.Prefix{})}, true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c := fastClient(WithSSRFGuard(tc.opts...))
			if !tc.blocked {
				getOK(t, c.Get, srv.URL)
				return
			}

			_, err := c.Get(srv.URL)
			require.ErrorIs(t, err, ErrSSRFBlocked)
		})
	}
}

func TestSSRFAddressClassification(t *testing.T) {
	testCases := []struct {
		addr    string
		blocked bool
	}{
		{"0.0.0.0", true}, {"0.1.2.3", true}, {"10.0.0.1", true}, {"100.64.0.1", true}, {"100.100.100.200", true},
		{"127.8.8.8", true}, {"169.254.169.254", true}, {"168.63.129.16", true}, {"172.31.255.255", true},
		{"192.0.0.192", true}, {"192.0.2.1", true}, {"192.168.0.1", true}, {"198.19.0.1", true},
		{"198.51.100.1", true}, {"203.0.113.1", true}, {"224.0.0.1", true}, {"240.0.0.1", true},
		{"255.255.255.255", true},
		{"::", true}, {"::1", true}, {"::127.0.0.1", true}, {"::ffff:10.0.0.1", true}, {"fe80::1%en0", true},
		{"fec0::1", true}, {"fd00:ec2::254", true}, {"ff02::1", true}, {"2001:db8::1", true},
		{"2001::1", true}, {"2002:7f00:1::", true}, {"3fff::1", true}, {"100::1", true},
		{"64:ff9b::10.0.0.1", true}, {"64:ff9b::169.254.169.254", true}, {"64:ff9b:1::1", true},

		{"1.1.1.1", false}, {publicIP, false}, {"172.32.0.1", false}, {"100.128.0.1", false},
		{"223.255.255.255", false}, {"2606:2800:220:1::1", false}, {"2001:4860:4860::8888", false},
		{"::ffff:1.1.1.1", false}, {"64:ff9b::1.1.1.1", false},
	}
	for _, tc := range testCases {
		t.Run(tc.addr, func(t *testing.T) {
			err := (&ssrfGuard{}).check(netip.MustParseAddr(tc.addr))
			if tc.blocked {
				require.ErrorIs(t, err, ErrSSRFBlocked)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestSSRFRulesSeeThroughNAT64(t *testing.T) {
	ten := netip.MustParsePrefix("10.0.0.0/8")
	addr := netip.MustParseAddr("64:ff9b::10.0.0.1")
	assert.NoError(t, (&ssrfGuard{allow: []netip.Prefix{ten}}).check(addr))
	assert.ErrorIs(t, (&ssrfGuard{
		allow: []netip.Prefix{netip.MustParsePrefix("64:ff9b::/96")},
		deny:  []netip.Prefix{ten},
	}).check(addr), ErrSSRFBlocked)
}

func TestDenyPrivateRedirectsSeesThroughNAT64(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://[64:ff9b::a9fe:a9fe]/", nil)
	require.NoError(t, err)
	assert.Error(t, DenyPrivateRedirects(req, nil))
}

func TestSSRFGuardRefusesTransportsItCannotGuard(t *testing.T) {
	var used atomic.Int32

	rt := RoundTripFunc(func(*http.Request) (*http.Response, error) {
		used.Add(1)
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})

	dialTLS := func(context.Context, string, string) (net.Conn, error) {
		used.Add(1)
		return nil, io.EOF
	}
	for name, base := range map[string]http.RoundTripper{
		"not a Transport": rt,
		"nil Transport":   (*http.Transport)(nil),
		"DialTLSContext":  &http.Transport{DialTLSContext: dialTLS},
		//nolint:staticcheck // Exercises detection of the deprecated Transport.DialTLS.
		"DialTLS": &http.Transport{DialTLS: func(n, a string) (net.Conn, error) { return dialTLS(nil, n, a) }},
	} {
		t.Run(name, func(t *testing.T) {
			c := fastClient(WithSSRFGuard(), WithHTTPClient(&http.Client{Transport: base}))
			_, err := c.Get("https://" + publicIP)
			require.ErrorIs(t, err, ErrSSRFBlocked)
		})
	}

	t.Run("replaced DefaultTransport", func(t *testing.T) {
		swapDefaultTransport(t, rt)

		_, err := fastClient(WithSSRFGuard(), WithHTTPClient(&http.Client{})).Get("http://" + publicIP)
		require.ErrorIs(t, err, ErrSSRFBlocked)
	})
	assert.Zero(t, used.Load(), "an unguardable transport was used")
}

func TestSSRFGuardLeavesCallersClientAlone(t *testing.T) {
	srv, _ := hitServer(t)
	tr := &http.Transport{}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: tr}
	_, err := fastClient(WithSSRFGuard(), WithHTTPClient(hc)).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	require.Same(t, tr, hc.Transport)
	getOK(t, hc.Get, srv.URL)
}

func TestSSRFGuardKeepsTLSAndHTTP2(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	pool := srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	tr := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: pool}}
	c := fastClient(WithHTTPClient(&http.Client{Transport: tr}), WithSSRFGuard(WithSSRFAllow(loopback)))
	resp, err := c.Get(srv.URL)
	require.NoError(t, err)

	defer resp.Body.Close()

	assert.Equal(t, 2, resp.ProtoMajor)

	plain := newSSRFTransport(&http.Transport{}, nil).(*ssrfTransport)
	assert.True(t, plain.direct.ForceAttemptHTTP2, "our dialer must not turn off a plain Transport's HTTP/2")

	again := newSSRFTransport(plainUsed(), nil).(*ssrfTransport)
	assert.True(t, again.direct.ForceAttemptHTTP2, "nor a used one's")

	custom := newSSRFTransport(&http.Transport{TLSClientConfig: &tls.Config{}}, nil).(*ssrfTransport)
	assert.False(t, custom.direct.ForceAttemptHTTP2, "HTTP/2 stays off where net/http has it off")
}

func TestSSRFGuardBeneathETagCache(t *testing.T) {
	srv, _ := hitServer(t)
	_, err := fastClient(WithETagCache(NewMemoryCache(4)), WithSSRFGuard()).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
}

func TestSSRFGuardBlockDoesNotOpenCircuit(t *testing.T) {
	srv, _ := hitServer(t)

	c := fastClient(WithSSRFGuard(), WithCircuitBreaker(NewCircuitBreaker(WithFailureThreshold(1))))
	for range 3 {
		_, err := c.Get(srv.URL)
		require.ErrorIs(t, err, ErrSSRFBlocked)
	}
}

func TestSSRFDialerKeepsCallersControl(t *testing.T) {
	srv, _ := hitServer(t)

	var calls atomic.Int32

	count := func(string, string, syscall.RawConn) error { calls.Add(1); return nil }
	for name, d := range map[string]*net.Dialer{
		"Control": {Control: count},
		"ControlContext": {ControlContext: func(_ context.Context, n, a string, c syscall.RawConn) error {
			return count(n, a, c)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			calls.Store(0)
			getOK(t, fastClient(WithSSRFGuard(WithSSRFAllow(loopback), WithSSRFDialer(d))).Get, srv.URL)
			assert.Equal(t, int32(1), calls.Load())

			_, err := fastClient(WithSSRFGuard(WithSSRFDialer(d))).Get(srv.URL)
			require.ErrorIs(t, err, ErrSSRFBlocked)
			assert.Equal(t, int32(1), calls.Load(), "a blocked address must not reach the caller's hook")
		})
	}
}

func TestSSRFGuardChecksTransportsOwnProxy(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	c := fastClient(WithSSRFGuard(), WithHTTPClient(&http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}))
	getOK(t, c.Get, "http://"+publicIP+"/")
	_, err := c.Get("http://169.254.169.254/")
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Equal(t, int32(1), hits.Load(), "proxy hits")
}

func TestSSRFGuardWithoutProxy(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	hc := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}
	srv, _ := hitServer(t)
	getOK(t, fastClient(WithHTTPClient(hc), WithProxy(nil), WithSSRFGuard(WithSSRFAllow(loopback))).Get, srv.URL)
	assert.Zero(t, hits.Load(), "proxy hits")
}

func TestSSRFProxy(t *testing.T) {
	proxy, hits, target := proxyServer(t)
	c := fastClient(WithSSRFGuard(), WithProxy(http.ProxyURL(proxy)))

	getOK(t, c.Get, "http://"+publicIP+"/x")
	assert.Equal(t, "http://"+publicIP+"/x", target.Load())
	hits.Store(0)

	for _, u := range []string{
		"http://127.0.0.1/", "http://169.254.169.254/", "https://169.254.169.254/", "http://[::1]/",
		"http://localhost/", "http://x.localhost/", "http://localhost./", "http://127.0.0.1./",
		"http://2130706433/", "http://0x7f.1/", "http://127.1/", "http://0177.0.0.1/", "http://127.1./",
		"http://１２７.0.0.1/",
		proxy.String(),
	} {
		t.Run(u, func(t *testing.T) {
			_, err := c.Get(u)
			require.ErrorIs(t, err, ErrSSRFBlocked)
		})
	}

	assert.Zero(t, hits.Load(), "the proxy was asked for a blocked target")
}

func TestSSRFProxyChecksHostHeader(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	c := fastClient(WithSSRFGuard(), WithProxy(http.ProxyURL(proxy)))

	for name, change := range map[string]func(*http.Request){
		"Host":   func(r *http.Request) { r.Host = "169.254.169.254:80" },
		"Opaque": func(r *http.Request) { r.URL.Opaque = "//169.254.169.254/" },
	} {
		t.Run(name, func(t *testing.T) {
			req := newReq(t, "http://"+publicIP+"/")
			change(req.Request)
			_, err := c.DoRequest(req)
			require.ErrorIs(t, err, ErrSSRFBlocked)
		})
	}

	assert.Zero(t, hits.Load(), "proxy hits")
}

func TestSSRFProxyDirectRequestsStayGuarded(t *testing.T) {
	srv, hits := hitServer(t)
	none := func(*http.Request) (*url.URL, error) { return nil, nil }
	_, err := fastClient(WithSSRFGuard(), WithProxy(none)).Get(srv.URL)
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Zero(t, hits.Load(), "server hits")
}

func TestSSRFProxyResolvesNames(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	dns := stubDNS(t, map[string][]string{"public.example": {publicIP}, "internal.example": {"10.0.0.1"}})
	c := fastClient(WithProxy(http.ProxyURL(proxy)), WithSSRFGuard(WithSSRFDialer(&net.Dialer{Resolver: dns})))

	getOK(t, c.Get, "http://public.example/")
	getOK(t, c.Get, "http://only-the-proxy-knows.example/")
	assert.Equal(t, int32(2), hits.Load(), "proxy hits")

	_, err := c.Get("http://internal.example/")
	require.ErrorIs(t, err, ErrSSRFBlocked)
	assert.Equal(t, int32(2), hits.Load(), "the proxy was asked for a blocked target")
}

func TestSSRFGuardStopsDNSRebinding(t *testing.T) {
	srv, hits := hitServer(t)
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	dns := stubDNS(t, map[string][]string{"rebind.example": {publicIP, "127.0.0.1"}})

	first, err := dns.LookupNetIP(context.Background(), "ip4", "rebind.example")
	require.NoError(t, err)
	require.Equal(t, publicIP, first[0].String())

	c := fastClient(WithSSRFGuard(WithSSRFDialer(&net.Dialer{Resolver: dns})))
	_, err = c.Get("http://rebind.example:" + port + "/")
	require.ErrorIs(t, err, ErrSSRFBlocked)
	require.ErrorContains(t, err, "127.0.0.1")
	assert.Zero(t, hits.Load(), "server hits")
}

func plainUsed() *http.Transport {
	tr := &http.Transport{}
	tr.Clone()

	return tr
}

func stubDNS(t *testing.T, answers map[string][]string) *net.Resolver {
	t.Helper()

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { pc.Close() })

	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}

			var labels []string

			i := 12
			for i < n && buf[i] != 0 {
				l := int(buf[i])
				labels = append(labels, string(buf[i+1:i+1+l]))
				i += l + 1
			}

			end := i + 5
			isA := buf[i+2] == 1
			name := strings.ToLower(strings.Join(labels, "."))
			addrs, known := answers[name]

			msg := append([]byte{buf[0], buf[1], 0x81, 0x80, 0, 1, 0, 0, 0, 0, 0, 0}, buf[12:end]...)

			switch {
			case !known:
				msg[3] |= 3
			case isA:
				msg[7] = 1
				ip := netip.MustParseAddr(addrs[0]).As4()
				msg = append(append(msg, 0xc0, 12, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4), ip[:]...)

				if len(addrs) > 1 {
					answers[name] = addrs[1:]
				}
			}

			_, _ = pc.WriteTo(msg, from)
		}
	}()

	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "udp", pc.LocalAddr().String())
	}}
}
