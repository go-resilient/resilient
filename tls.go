package resilient

import (
	"crypto/tls"
	"fmt"
	"net/http"
)

// WithTLSClientConfig makes the Client connect to servers with cfg, such as one with the root certificates of a private
// CA, a client certificate for mutual TLS (RFC 8705), or a restricted set of versions and cipher suites. nil means
// net/http's defaults.
//
// New installs it on a copy of the configured HTTPClient's transport, beneath WithProxy, WithSSRFGuard and WithETagCache,
// so given to Clone it changes the TLS settings of a guarded Client, whose transport can't be reached from outside, and
// keeps the guard. The transport must be an *[http.Transport] without DialTLS or DialTLSContext, which would ignore cfg;
// otherwise every request fails (see Client.Err). cfg itself is copied, and later changes to it aren't seen.
func WithTLSClientConfig(cfg *tls.Config) Option {
	return func(c *Client) { c.tls = &tlsConfig{config: cfg.Clone()} }
}

func (c *Client) installTLS() {
	hc := c.copyHTTPClient()

	bt, ok := hc.Transport.(*http.Transport)
	if !ok || bt == nil {
		c.tlsErr = fmt.Errorf("client: can't set a TLS config on a %T", hc.Transport)
		return
	}

	if bt.DialTLS != nil || bt.DialTLSContext != nil { //nolint:staticcheck // DialTLS still works, so it must be caught.
		c.tlsErr = fmt.Errorf("client: can't set a TLS config on a transport with DialTLS or DialTLSContext")
		return
	}

	t := cloneTransport(bt)
	t.TLSClientConfig = c.tls.config.Clone()
	hc.Transport = t
	c.HTTPClient = hc
}
