package resilient

import "net/http"

// SSRFProtection says how far a Client is guarded against connecting to addresses that aren't on the public internet.
type SSRFProtection int

const (
	// SSRFUnprotected means that no guard is installed, or that something was put in its place since.
	SSRFUnprotected SSRFProtection = iota

	// SSRFProtectedDirect means that a guard checks every connection the Client makes to a server, but that requests
	// may go through a proxy, which connects to the server out of the guard's sight (see WithSSRFGuard). It is the answer
	// for a guard on the default transport, which takes its proxy from the environment, whether or not one is set there;
	// WithSSRFNoProxy makes it SSRFProtected.
	SSRFProtectedDirect

	// SSRFProtected means that a guard checks every connection: it uses no proxy. It is also the answer for a Client
	// whose guard refuses every request (see Client.Err), which never connects.
	SSRFProtected
)

// SSRFProtection reports how the Client's transport is guarded, for code that takes a Client from its caller and sends
// it to untrusted URLs. It recognises a guard installed by WithSSRFGuard or NewSSRFTransport, also beneath the cache of
// WithETagCache, but not one that another RoundTripper wraps. Middleware that sends requests by other means isn't seen.
func (c *Client) SSRFProtection() SSRFProtection {
	switch t := unwrapCache(c.httpClient().Transport).(type) {
	case *refusingTransport:
		return SSRFProtected
	case *ssrfTransport:
		if t.proxied != nil {
			return SSRFProtectedDirect
		}

		return SSRFProtected
	}

	return SSRFUnprotected
}

// Err returns the configuration error that makes every request of the Client fail, or nil: an invalid WithProxyURL, a
// transport that WithProxy or WithTLSClientConfig can't be applied to, or one that WithSSRFGuard can't guard (the error
// then wraps ErrSSRFBlocked). Check it after New or Clone to find such a mistake before the first request does.
func (c *Client) Err() error {
	if c.configErr != nil {
		return c.configErr
	}

	if c.tlsErr != nil {
		return c.tlsErr
	}

	if t, ok := unwrapCache(c.httpClient().Transport).(*refusingTransport); ok {
		return t.err
	}

	return nil
}

// Transport returns the transport the Client's connections are made with when that is an *[http.Transport] that no
// guard changes, looking beneath the cache of WithETagCache, and otherwise the RoundTripper found there. It is for
// inspecting a Client's settings; the transport must not be changed.
func (c *Client) Transport() http.RoundTripper { return unwrapCache(c.httpClient().Transport) }

func unwrapCache(rt http.RoundTripper) http.RoundTripper {
	for {
		t, ok := rt.(*cacheTransport)
		if !ok {
			return rt
		}

		rt = t.direct
		if r, ok := rt.(responseOrError); ok {
			rt = r.next
		}
	}
}
