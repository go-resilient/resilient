package resilient

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// WithProxy makes the Client send each request through the proxy that proxy returns for it, like http.Transport.Proxy.
// Use [http.ProxyFromEnvironment] for the HTTP_PROXY, HTTPS_PROXY and NO_PROXY environment variables, WithProxyURL for one
// fixed proxy, and nil for no proxy.
//
// Without it the transport's own setting applies: a Client from New uses [http.DefaultTransport]'s, which is
// [http.ProxyFromEnvironment] unless changed, while one given WithHTTPClient uses that client's, which for an
// &[http.Transport]{} is no proxy.
//
// New installs the proxy after all other options, on a copy of the configured HTTPClient's transport. That must be an
// *[http.Transport]; otherwise every request fails.
func WithProxy(proxy func(*http.Request) (*url.URL, error)) Option {
	return func(c *Client) { c.proxy = &proxyConfig{proxy: proxy} }
}

// WithProxyURL makes the Client send every request through the proxy at rawURL, whatever the environment says. It may
// hold credentials, and its scheme is http, https, socks5 or socks5h; without one, http is assumed. If rawURL is
// invalid, every request fails. See WithProxy.
func WithProxyURL(rawURL string) Option {
	u, err := parseProxyURL(rawURL)
	return func(c *Client) { c.proxy = &proxyConfig{proxy: http.ProxyURL(u), err: err} }
}

// parseProxyURL's errors leave rawURL out, as it may hold a password.
func parseProxyURL(rawURL string) (*url.URL, error) {
	if !strings.Contains(rawURL, "://") {
		rawURL = "http://" + rawURL
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, errors.New("client: invalid proxy URL")
	}

	switch u.Scheme {
	case schemeHTTP, schemeHTTPS, "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("client: invalid proxy URL: unsupported scheme %q", u.Scheme)
	}

	if u.Hostname() == "" {
		return nil, errors.New("client: invalid proxy URL: no host")
	}

	return u, nil
}

func (c *Client) installProxy() {
	if c.proxy.err != nil {
		c.configErr = c.proxy.err
		return
	}

	hc := c.copyHTTPClient()

	bt, ok := hc.Transport.(*http.Transport)
	if !ok || bt == nil {
		c.configErr = fmt.Errorf("client: can't set a proxy on a %T", hc.Transport)
		return
	}

	t := cloneTransport(bt)
	t.Proxy = c.proxy.proxy
	hc.Transport = t
	c.HTTPClient = hc
}

// copyHTTPClient returns a copy of c.HTTPClient with its Transport set to the one it would use.
func (c *Client) copyHTTPClient() *http.Client {
	if c.HTTPClient == nil {
		return newHTTPClient()
	}

	hc := *c.HTTPClient
	if hc.Transport == nil {
		hc.Transport = http.DefaultTransport
	}

	return &hc
}

// cloneTransport is t.Clone, except that HTTP/2 stays on where t has it on. net/http decides that from fields that
// Clone fills in and callers of cloneTransport set, but records in t.TLSNextProto what it decided for t.
func cloneTransport(t *http.Transport) *http.Transport {
	t2 := t.Clone()
	if t.TLSNextProto["h2"] != nil {
		t2.ForceAttemptHTTP2 = true
	}

	return t2
}
