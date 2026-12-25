package resilient

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
)

// WithRedirectPolicy sets Client.RedirectPolicy.
func WithRedirectPolicy(f func(req *http.Request, via []*http.Request) error) Option {
	return func(c *Client) { c.RedirectPolicy = f }
}

// WithoutRedirects makes the Client return a redirect to the caller, with its body open, instead of following it. Use it
// when only the URL that was asked for may be sent the request or trusted for the answer. It sets Client.RedirectPolicy;
// see it for what this means for StandardClient.
func WithoutRedirects() Option {
	return WithRedirectPolicy(func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse })
}

// WithSensitiveHeaders adds to Client.SensitiveHeaders.
func WithSensitiveHeaders(names ...string) Option {
	return func(c *Client) { c.SensitiveHeaders = append(slices.Clone(c.SensitiveHeaders), names...) }
}

// DenyPrivateRedirects is a Client.RedirectPolicy refusing a redirect to an address that isn't on the public internet:
// loopback, private, link-local (including cloud metadata endpoints), carrier-grade NAT, reserved and so on, whether
// given literally or as a host name that resolves to one. The first request isn't checked. It checks the name when the
// redirect is followed, and the dial resolves it again, so a server that controls its DNS can still answer differently
// (DNS rebinding); WithSSRFGuard rules that out and checks first requests too. A name that doesn't resolve here is
// allowed, as it may only resolve through a proxy.
func DenyPrivateRedirects(req *http.Request, _ []*http.Request) error {
	host := req.URL.Hostname()
	if addr, err := netip.ParseAddr(host); err == nil {
		if privateAddr(addr) {
			return fmt.Errorf("%s is a private address", host)
		}

		return nil
	}

	addrs, err := net.DefaultResolver.LookupNetIP(req.Context(), "ip", host)
	if err != nil {
		return nil
	}

	for _, addr := range addrs {
		if privateAddr(addr) {
			return fmt.Errorf("%s resolves to private address %s", host, addr)
		}
	}

	return nil
}

// followingClient returns a copy of hc whose redirects, followed beneath the Middleware chain, get the same treatment
// as StandardClient's hops. hc's own CheckRedirect still runs, last, so what it sets on a hop is sent.
func (c *Client) followingClient(hc *http.Client) *http.Client {
	follow := *hc
	next := hc.CheckRedirect
	follow.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 0 && !c.chainMayCopy(via[0], append(via[1:len(via):len(via)], req)) {
			c.stripSensitive(req.Header, nil)
		}

		if len(via) > 0 && c.chainLeftOrigin(via[0], append(via[1:len(via):len(via)], req)) {
			req.Header.Del(HeaderReferer)
		}

		if err := c.checkPolicy(req, via); err != nil {
			if errors.Is(err, http.ErrUseLastResponse) {
				return http.ErrUseLastResponse // net/http compares it with ==.
			}

			return err
		}

		if next != nil {
			return next(req, via)
		}

		if len(via) >= maxRedirects {
			return fmt.Errorf("stopped after %d redirects", maxRedirects)
		}

		return nil
	}

	return &follow
}

func (c *Client) checkPolicy(req *http.Request, via []*http.Request) error {
	if c.RedirectPolicy == nil {
		return nil
	}

	if err := c.RedirectPolicy(req, via); err != nil {
		return fmt.Errorf("%w: %w", ErrRedirectBlocked, err)
	}

	return nil
}

// redirectVia returns the requests before req in its redirect chain, first request first, and whether it found the
// first request.
func redirectVia(req *http.Request) ([]*http.Request, bool) {
	var via []*http.Request
	for r := req; r.Response != nil; {
		if r.Response.Request == nil || len(via) >= maxRedirectChain {
			return nil, false
		}

		r = r.Response.Request
		via = append(via, r)
	}

	slices.Reverse(via)

	return via, true
}

func (c *Client) bareRedirect(req *http.Request) bool {
	if req.Response == nil {
		return false
	}

	via, ok := redirectVia(req)
	if !ok {
		return true // the first request is unknown: fail closed.
	}

	return !c.chainMayCopy(via[0], append(via[1:len(via):len(via)], req))
}

func (c *Client) chainMayCopy(initial *http.Request, hops []*http.Request) bool {
	return !slices.ContainsFunc(hops, func(h *http.Request) bool { return !c.mayCopyCredentials(initial.URL, h.URL) })
}

func (c *Client) chainLeftOrigin(initial *http.Request, hops []*http.Request) bool {
	return slices.ContainsFunc(hops, func(h *http.Request) bool { return !c.sameOrigin(initial.URL, h.URL) })
}

// scrubHop removes from hop, a StandardClient hop's headers, what the outer [http.Client] copied and it must not carry.
// Values that differ from the first request's were set for this hop by the outer client's CheckRedirect, so they stay.
func (c *Client) scrubHop(hop http.Header, req *http.Request) {
	via, ok := redirectVia(req)
	if !ok || len(via) == 0 {
		c.stripSensitive(hop, nil)
		hop.Del(HeaderReferer)

		return
	}

	hops := slices.Concat(via[1:], []*http.Request{req})
	if !c.chainMayCopy(via[0], hops) {
		c.stripSensitive(hop, via[0].Header)
	}

	if c.chainLeftOrigin(via[0], hops) {
		hop.Del(HeaderReferer)
	}
}

// stripSensitive deletes h's sensitive headers, whatever their spelling. With inherited set, it keeps those whose values
// aren't the ones in inherited.
func (c *Client) stripSensitive(h, inherited http.Header) {
	for k, vs := range h {
		if !c.sensitiveHeader(http.CanonicalHeaderKey(k)) {
			continue
		}

		if inherited == nil || slices.Equal(vs, inherited[k]) {
			delete(h, k)
		}
	}
}

func (c *Client) sensitiveHeader(canonical string) bool {
	return redirectSensitive[canonical] || slices.ContainsFunc(c.SensitiveHeaders, func(name string) bool {
		return strings.EqualFold(name, canonical)
	})
}

// mayCopyCredentials reports whether a hop to dest may carry the credentials of a chain that started at initial: dest is
// on initial's domain or a subdomain of it, reached without giving up TLS, on the same port (or by moving from http to
// https on the default ports). net/http looks only at the host, so a Do redirect relies on followingClient for the rest.
func (c *Client) mayCopyCredentials(initial, dest *url.URL) bool {
	ih, iok := c.hopHost(initial)

	dh, dok := c.hopHost(dest)
	if !iok || !dok {
		if ih == "" || ih != dh {
			return false
		}
	} else if !isDomainOrSubdomain(dh, ih) {
		return false
	}

	i, d := c.hopURL(initial), c.hopURL(dest)

	is, ds := strings.ToLower(i.Scheme), strings.ToLower(d.Scheme)
	if is == schemeHTTPS && ds != schemeHTTPS {
		return false
	}

	ip, dp := effectivePort(i), effectivePort(d)

	return ip == dp || (is == schemeHTTP && ds == schemeHTTPS && ip == "80" && dp == "443")
}

func (c *Client) sameOrigin(a, b *url.URL) bool {
	ah, aok := c.hopHost(a)

	bh, bok := c.hopHost(b)
	if ah == "" || ah != bh || aok != bok {
		return false
	}

	a, b = c.hopURL(a), c.hopURL(b)

	return strings.EqualFold(a.Scheme, b.Scheme) && effectivePort(a) == effectivePort(b)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}

	switch strings.ToLower(u.Scheme) {
	case schemeHTTP:
		return "80"
	case schemeHTTPS:
		return "443"
	}

	return ""
}

// hopURL returns u resolved against BaseURL when it is relative. Callers have seen hopHost find a host for u.
func (c *Client) hopURL(u *url.URL) *url.URL {
	if c.BaseURL != "" && u.Scheme == "" && u.Host == "" {
		if resolved, err := c.resolve(u); err == nil {
			return resolved
		}
	}

	return u
}

func (c *Client) hopHost(u *url.URL) (string, bool) {
	if u == nil {
		return "", false
	}

	if c.BaseURL != "" && u.Scheme == "" && u.Host == "" {
		resolved, err := c.resolve(u)
		if err != nil {
			return "", false
		}

		u = resolved
	}

	h := strings.ToLower(u.Hostname())

	return h, h != "" && isASCII(h)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}

	return true
}

func isDomainOrSubdomain(sub, parent string) bool {
	if sub == parent {
		return true
	}
	// A ':' or '%' means an IPv6 address (and its zone), never a subdomain: "::1%.www.example.com" is not a subdomain
	// of "www.example.com".
	if strings.ContainsAny(sub, ":%") {
		return false
	}

	if !strings.HasSuffix(sub, parent) {
		return false
	}

	return sub[len(sub)-len(parent)-1] == '.'
}
