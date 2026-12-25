package resilient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
)

// WithSSRFGuard makes the Client refuse to connect to addresses that aren't on the public internet: loopback, private,
// link-local (including cloud metadata endpoints), carrier-grade NAT, multicast, reserved, and IPv6 forms that embed
// such an IPv4 address. WithSSRFAllow and WithSSRFDeny adjust the set. Use it when request URLs, or the servers they
// name, aren't trusted.
//
// The address is checked as each connection is made, after DNS resolution, so first requests, redirects and retries are
// all covered, and a name can't be re-resolved to something else after the check. A refused request fails, without being
// retried whatever Client.CheckRetry says, with an error wrapping ErrSSRFBlocked.
//
// The check runs in the dialer's ControlContext, on the IP address and port of each socket just before it connects.
// That is equivalent to checking the remote address of the established connection, so there is nothing left to check
// after connecting. Connections to a proxy aren't checked at all, as the proxy is trusted (see below).
//
// A name that resolves to several addresses is dialed as [net.Dialer] dials it, each address checked before its
// attempt; a refused address fails at once and the next is tried. When the name has both IPv4 and IPv6 addresses, the
// family of the first address is tried first and the other is raced against it after FallbackDelay (300ms when 0;
// negative turns racing off). Addresses of one family are tried in turn, each given the time left divided by the
// addresses left, but at least 2s, so with the default 30s Timeout a first address that never answers holds up the
// second of two for 15s. Set Timeout and FallbackDelay with WithSSRFDialer; there is no shorter per-address delay.
//
// What isn't public follows the IANA IPv4 and IPv6 Special-Purpose Address Registries (RFC 6890 and its updates, as of
// 2026): every block they mark not globally reachable is refused, as are all IPv6 addresses outside 2000::/3 and all
// multicast. A few blocks they mark globally reachable are refused too: 192.0.0.0/24 and 2001::/23 whole, 6to4, the
// anycast blocks of AS112 and AMT, which serve no HTTP, and Azure's 168.63.129.16. IsPublicAddr reports it for an address. IPv4 addresses embedded by NAT64 are judged as IPv4 only under the well-known prefix
// 64:ff9b::/96; a NAT64 prefix a network chooses itself can't be recognised, so deny it with WithSSRFDeny.
//
// The Client's proxy, from WithProxy, the transport or the environment, is still used, and is trusted: it may have a
// private address. The guard is weaker through a proxy, which makes the final connection out of its sight. It checks the
// requested host before asking the proxy for it, by resolving it here, but the proxy resolves it again, so DNS rebinding
// is possible, and a name that doesn't resolve here is let through, as only the proxy may be able to resolve it. To rule
// those out, use WithSSRFNoProxy or a proxy that refuses internal addresses itself.
//
// New installs the guard after all other options, on a copy of the configured HTTPClient's transport, whose Dial and
// DialContext are replaced (see WithSSRFDialer), or used with checked addresses with WithSSRFTransportDial. A transport it can't guard, which is anything but an *[http.Transport]
// without DialTLS and DialTLSContext, is never used: every request fails with ErrSSRFBlocked. Replacing
// Client.HTTPClient after New removes the guard (guard the replacement with NewSSRFTransport, or use Client.Clone), and
// Middleware that sends requests by other means isn't covered.
//
// A second WithSSRFGuard, such as one given to Clone, replaces the first, unless it has WithSSRFKeepGuard. Client.Err
// reports a transport that can't be guarded, and Client.SSRFProtection whether a Client is guarded.
func WithSSRFGuard(opts ...SSRFOption) Option {
	return func(c *Client) {
		cfg := &ssrfConfig{opts: opts}
		if newSSRFGuard(opts).keep {
			cfg.prev = c.ssrf
		}

		c.ssrf = cfg
	}
}

// WithSSRFKeepGuard adds the guard to the one the Client already has from WithSSRFGuard, instead of replacing it: an
// address must then pass both. Give it to Clone to put a guard on a Client from elsewhere, whose own guard may refuse
// addresses that yours doesn't know of. The proxy is ignored if either guard has WithSSRFNoProxy. The dialer, the
// resolver and WithSSRFTransportDial carry over from the first guard unless this one sets its own.
func WithSSRFKeepGuard() SSRFOption {
	return func(g *ssrfGuard) { g.keep = true }
}

// IsPublicAddr reports whether addr is on the public internet, as WithSSRFGuard judges it: false for the addresses it
// refuses by default, and for an invalid one. The zone is ignored, and an IPv4-mapped IPv6 address is judged as IPv4.
func IsPublicAddr(addr netip.Addr) bool { return !privateAddr(addr) }

func newSSRFGuard(opts []SSRFOption) *ssrfGuard {
	g := &ssrfGuard{dialer: net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}}

	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}

	return g
}

// addTo puts g on top of inner, the guard of the transport it is installed on.
func (g *ssrfGuard) addTo(inner *ssrfGuard) {
	g.inner = inner
	g.noProxy = g.noProxy || inner.noProxy
	g.transportDial = g.transportDial || inner.transportDial

	if !g.dialerSet {
		g.dialer, g.dialerSet = inner.dialer, inner.dialerSet
	}

	if g.resolver == nil {
		g.resolver = inner.resolver
	}
}

// WithSSRFAllow lets the guard connect to addresses in prefixes although they aren't public. WithSSRFDeny takes
// precedence.
func WithSSRFAllow(prefixes ...netip.Prefix) SSRFOption {
	return func(g *ssrfGuard) {
		for _, p := range prefixes {
			g.allow = append(g.allow, unmapPrefix(p))
		}
	}
}

// WithSSRFDeny makes the guard also refuse addresses in prefixes, such as public addresses of your own. It takes
// precedence over WithSSRFAllow. An invalid prefix makes the guard refuse every address.
func WithSSRFDeny(prefixes ...netip.Prefix) SSRFOption {
	return func(g *ssrfGuard) {
		for _, p := range prefixes {
			if !p.IsValid() {
				g.denyAll = true
				continue
			}

			g.deny = append(g.deny, unmapPrefix(p))
		}
	}
}

// WithSSRFNoProxy makes the guard ignore every proxy, whether set by WithProxy, the transport or the environment, and
// connect to every server directly, checking each address it connects to. This is the strict setting for untrusted
// URLs. Unlike WithProxy(nil), it travels with the guard: it overrides WithProxy and WithProxyURL, whatever their order,
// and a proxy on a transport given to NewSSRFTransport. An invalid WithProxyURL still fails every request.
func WithSSRFNoProxy() SSRFOption {
	return func(g *ssrfGuard) { g.noProxy = true }
}

// WithSSRFDialer makes the guard connect with a copy of d, for its timeouts, Resolver and so on. Its Control or
// ControlContext runs for the addresses the guard lets through. The default has net/http's usual 30s timeout and
// keep-alive.
func WithSSRFDialer(d *net.Dialer) SSRFOption {
	return func(g *ssrfGuard) {
		if d != nil {
			g.dialer, g.dialerSet = *d, true
		}
	}
}

func (c *Client) installSSRFGuard() {
	hc := c.copyHTTPClient()
	hc.Transport = c.ssrf.install(hc.Transport)
	c.HTTPClient = hc
}

// install returns base guarded as cfg says, first by the guards cfg is added to.
func (cfg *ssrfConfig) install(base http.RoundTripper) http.RoundTripper {
	if cfg.prev != nil {
		base = cfg.prev.install(base)
	}

	return NewSSRFTransport(base, cfg.opts...)
}

// NewSSRFTransport returns a transport that sends requests through a copy of base, refusing to connect to addresses
// that aren't on the public internet, as WithSSRFGuard does for a Client; see it for what is checked, how a proxy is
// treated and what opts can change. Use it to guard a plain [http.Client], or a transport set up after New. base itself
// is never modified, and later changes to it aren't seen: the guard sends through copies, with connection pools of
// their own. nil means a clone of [http.DefaultTransport], or, if that has been replaced by something other than an
// *[http.Transport], a transport with net/http's default settings, as New uses.
//
// The proxy base names, which for [http.DefaultTransport] is the one in the HTTP_PROXY, HTTPS_PROXY and NO_PROXY
// environment variables, is trusted, as WithSSRFGuard describes. For untrusted URLs, pass WithSSRFNoProxy:
//
//	hc := &http.Client{Transport: NewSSRFTransport(nil, WithSSRFNoProxy())}
//
// base must be an *[http.Transport] without DialTLS or DialTLSContext, or a transport NewSSRFTransport returned, to
// whose guard this one is then added (see WithSSRFKeepGuard). The guard replaces its Dial and DialContext, unless
// WithSSRFTransportDial is given. One that can't be guarded is never used: every request fails with an error wrapping
// ErrSSRFBlocked and ErrRequestNotSent. So does every request on Plan 9, where net doesn't run the dialer's
// ControlContext, in which the guard checks addresses, unless WithSSRFTransportDial or WithSSRFResolver is given.
func NewSSRFTransport(base http.RoundTripper, opts ...SSRFOption) http.RoundTripper {
	g := newSSRFGuard(opts)

	switch t := base.(type) {
	case nil:
		base = newHTTPClient().Transport
	case *refusingTransport:
		return t
	case *ssrfTransport:
		g.addTo(t.guard)
		base = t.base
	}

	if !dialControlRuns && !g.resolvesItself() {
		return refuseAll(fmt.Errorf("%w: net doesn't run Dialer.ControlContext on %s", ErrSSRFBlocked, runtime.GOOS))
	}

	bt, ok := base.(*http.Transport)
	if !ok || bt == nil {
		return refuseAll(fmt.Errorf("%w: can't guard a %T", ErrSSRFBlocked, base))
	}

	if bt.DialTLS != nil || bt.DialTLSContext != nil { //nolint:staticcheck // DialTLS still works, so it must be caught
		return refuseAll(fmt.Errorf("%w: can't guard a transport with DialTLS or DialTLSContext", ErrSSRFBlocked))
	}

	clone := func(dial dialFunc, proxy func(*http.Request) (*url.URL, error)) *http.Transport {
		t := cloneTransport(bt)
		t.Dial = nil //nolint:staticcheck
		t.DialContext = dial
		t.Proxy = proxy

		return t
	}

	own := transportDialFunc(bt)
	t := &ssrfTransport{guard: g, base: bt, direct: clone(g.guardedDial(own), nil)}

	if bt.Proxy != nil && !g.noProxy {
		g.proxy = bt.Proxy
		// Its own transport, so that only connections to the proxy skip the guarded dialer.
		dial := g.dialer.DialContext
		if g.transportDial && own != nil {
			dial = own
		}

		t.proxied = clone(dial, chosenProxy)
	}

	return t
}

// dialControlRuns reports whether net calls Dialer.ControlContext, where the guard checks addresses: on Plan 9 it
// doesn't, so the guard would let every address through.
const dialControlRuns = runtime.GOOS != "plan9"

func refuseAll(err error) http.RoundTripper { return &refusingTransport{err: err} }

// refusingTransport fails every request with err. A pointer, so that transports can be compared (see sameTransport).
type refusingTransport struct{ err error }

func (t *refusingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	closeBody(req)
	return nil, notSentUnlessRedirected(req, t.err)
}

// chosenProxy is a Transport.Proxy returning the proxy RoundTrip chose, so that the choice is made only once.
func chosenProxy(req *http.Request) (*url.URL, error) {
	u, _ := req.Context().Value(ssrfProxyKey{}).(*url.URL)
	if u == nil {
		return nil, fmt.Errorf("%w: no proxy chosen", ErrSSRFBlocked)
	}

	return u, nil
}

func (t *ssrfTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.proxied != nil && req.URL != nil {
		proxyURL, err := t.guard.proxy(req)
		if err == nil && proxyURL != nil {
			err = t.guard.checkProxied(req)
		}

		if err != nil {
			closeBody(req)
			return nil, notSentUnlessRedirected(req, err)
		}

		if proxyURL != nil {
			resp, err := t.proxied.RoundTrip(req.WithContext(context.WithValue(req.Context(), ssrfProxyKey{}, proxyURL)))
			if resp != nil {
				resp.Request = req
			}

			return resp, err
		}
	}

	resp, err := t.direct.RoundTrip(req)
	if errors.Is(err, ErrSSRFBlocked) {
		err = notSentUnlessRedirected(req, err)
	}

	return resp, err
}

func (t *ssrfTransport) CloseIdleConnections() {
	t.direct.CloseIdleConnections()

	if t.proxied != nil {
		t.proxied.CloseIdleConnections()
	}
}

// notSentUnlessRedirected marks err with ErrRequestNotSent, unless req is a redirect hop, whose first request was sent.
func notSentUnlessRedirected(req *http.Request, err error) error {
	if req.Response != nil {
		return err
	}

	return fmt.Errorf("%w: %w", ErrRequestNotSent, err)
}

func (g *ssrfGuard) guardedDialer() *net.Dialer {
	d := g.dialer
	control, controlContext := d.Control, d.ControlContext
	d.Control = nil
	d.ControlContext = func(ctx context.Context, network, address string, c syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("%w: %s is not an IP address", ErrSSRFBlocked, address)
		}

		if err := g.check(ap.Addr()); err != nil {
			return err
		}

		switch {
		case controlContext != nil:
			return controlContext(ctx, network, address, c)
		case control != nil:
			return control(network, address, c)
		}

		return nil
	}

	return &d
}

func (g *ssrfGuard) check(addr netip.Addr) error {
	addr = addr.WithZone("").Unmap()

	forms := []netip.Addr{addr}
	if v4, ok := nat64Embedded(addr); ok {
		forms = append(forms, v4)
	}

	in := func(prefixes []netip.Prefix) bool {
		return slices.ContainsFunc(forms, func(a netip.Addr) bool { return prefixesContain(prefixes, a) })
	}
	if g.denyAll || in(g.deny) || (!in(g.allow) && privateAddr(addr)) {
		return fmt.Errorf("%w: %s", ErrSSRFBlocked, addr)
	}

	if g.inner != nil {
		return g.inner.check(addr)
	}

	return nil
}

// checkProxied checks every host a proxy could be asked for by req: net/http names the target of a plain HTTP request
// from Request.Host when it is set.
func (g *ssrfGuard) checkProxied(req *http.Request) error {
	if req.URL.Opaque != "" {
		return fmt.Errorf("%w: opaque URL sent through a proxy", ErrSSRFBlocked)
	}

	if err := g.checkHost(req.Context(), req.URL.Hostname()); err != nil {
		return err
	}

	if req.Host == "" || req.Host == req.URL.Host {
		return nil
	}

	return g.checkHost(req.Context(), (&url.URL{Host: req.Host}).Hostname())
}

func (g *ssrfGuard) checkHost(ctx context.Context, host string) error {
	if addr, err := netip.ParseAddr(host); err == nil {
		return g.check(addr)
	}
	// A proxy may read more spellings as an address (2130706433, 0x7f.1, full-width digits) than Go does, so refuse
	// what could be one instead of treating it as a name that doesn't resolve.
	name := strings.ToLower(strings.TrimSuffix(host, "."))
	if !plainHostName(name) {
		return fmt.Errorf("%w: %q is not a plain host name", ErrSSRFBlocked, host)
	}

	if name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return g.check(netip.AddrFrom4([4]byte{127, 0, 0, 1}))
	}

	addrs, err := g.lookup(ctx, "ip", name)
	if err != nil {
		return nil // it may only resolve through the proxy.
	}

	for _, addr := range addrs {
		if err := g.check(addr); err != nil {
			return fmt.Errorf("%s: %w", host, err)
		}
	}

	return nil
}

// plainHostName reports whether name, in lower case, is ASCII letters, digits, '-', '_' and '.', and doesn't end in a
// number, which is what makes URL parsers read a host as an IPv4 address.
func plainHostName(name string) bool {
	for _, r := range name {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' && r != '.' {
			return false
		}
	}

	last := name[strings.LastIndexByte(name, '.')+1:]
	if hex, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(hex, "0123456789abcdef") != ""
	}

	return strings.Trim(last, "0123456789") != ""
}

// nat64Embedded returns the IPv4 address a NAT64 gateway connects to for addr. Networks without IPv4 reach public IPv4
// servers this way, so these addresses are judged by the IPv4 one.
func nat64Embedded(addr netip.Addr) (netip.Addr, bool) {
	if !nat64.Contains(addr) {
		return netip.Addr{}, false
	}

	b := addr.As16()

	return netip.AddrFrom4([4]byte(b[12:])), true
}

// privateAddr reports whether addr isn't a public internet address.
func privateAddr(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	if v4, ok := nat64Embedded(addr); ok {
		addr = v4
	}

	if addr.Is6() && !publicIPv6.Contains(addr) {
		return true
	}

	return !addr.IsValid() || prefixesContain(nonPublic, addr)
}

func prefixesContain(prefixes []netip.Prefix, addr netip.Addr) bool {
	return slices.ContainsFunc(prefixes, func(p netip.Prefix) bool { return p.Contains(addr) })
}

// unmapPrefix turns a prefix of IPv4-mapped IPv6 addresses into the IPv4 one, as addresses are unmapped before matching.
func unmapPrefix(p netip.Prefix) netip.Prefix {
	if p.Addr().Is4In6() && p.Bits() >= 96 {
		return netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
	}

	return p
}
