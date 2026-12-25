package resilient

import (
	"net/http"
	"net/url"
	"sync"
)

// RoundTripper adapts a Client to [http.RoundTripper] so retries can be used by code that expects a plain *[http.Client]. A
// nil Client uses New().
//
// Like any transport it does not follow redirects: a 3xx is returned to the enclosing [http.Client], whose CheckRedirect
// and Jar apply to every hop, and each hop is retried on its own. Client.RedirectPolicy is still asked about each hop
// that client follows, and an error from it, [http.ErrUseLastResponse] included, fails the hop; to have the redirect
// returned, set CheckRedirect on the enclosing client. Once a hop leaves the first request's domain and its
// subdomains, gives up TLS or changes port, that hop and every later one get no sensitive headers (see
// Client.SensitiveHeaders) and skip Client.Middleware, so BearerAuth tokens are not sent to the redirect target. Beneath RoundTrip each hop is a request of its own: the copy that Middleware, hooks and the
// RateLimiter see has a nil Response, so the rate limiter credits the answer to the hop's host, the one it waited on.
//
// When retries end on a response, such as a last 429 or 503, RoundTrip returns a *RetryError and not the response,
// unlike an [http.Transport]; code that reads error bodies wants WithRoundTripperLastResponse (or an ErrorHandler).
//
// The Client's HTTPClient is captured, with redirect-following disabled on a copy, the first time RoundTrip or
// CloseIdleConnections is called.
type RoundTripper struct {
	Client *Client

	once sync.Once
	// copy of Client's HTTPClient that returns 3xx responses.
	httpClient *http.Client
}

func (rt *RoundTripper) init() {
	if rt.Client == nil {
		rt.Client = New()
	}

	hc := *rt.Client.httpClient()
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	rt.httpClient = &hc
}

// CloseIdleConnections closes the Client's connections that aren't in use; [http.Client.CloseIdleConnections] calls it.
func (rt *RoundTripper) CloseIdleConnections() {
	rt.once.Do(rt.init)
	rt.httpClient.CloseIdleConnections()
}

// RoundTrip implements [http.RoundTripper], sending req through the Client.
func (rt *RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.once.Do(rt.init)

	if req.Response != nil {
		via, _ := redirectVia(req)
		if err := rt.Client.checkPolicy(req, via); err != nil {
			if req.Body != nil {
				req.Body.Close()
			}

			return nil, err
		}
	}

	r, err := FromRequest(req)
	if err != nil {
		return nil, err
	}

	r.bare = rt.Client.bareRedirect(req)
	r.lastResponse = rt.Client.RoundTripperLastResponse

	if req.Response != nil {
		rt.Client.scrubHop(r.Header, req)
	}
	// The inner client sends this hop as a request of its own and never follows its redirects, so cut it off from the
	// outer client's hop chain: the rate limiter, which credits a response to the first request of its chain, must
	// credit this hop's host, the one it waited on. req keeps its Response; r holds a clone.
	r.Response = nil

	resp, err := rt.Client.do(r, rt.httpClient)
	if err != nil && resp != nil {
		// A RoundTripper must not return both; an ErrorHandler may.
		discardReturned(resp)
		resp = nil
	}
	// http.Client wraps transport errors in *url.Error itself; unwrap the inner client's to avoid double wrapping.
	if uerr, ok := err.(*url.Error); ok {
		return nil, uerr.Err
	}

	if resp != nil {
		// Like http.Transport, describe the request we were given, not the prepared copy (which may carry credentials
		// middleware added), so bareRedirect can walk the outer client's hop chain exactly.
		resp.Request = req
	}

	return resp, err
}

// StandardClient returns an *[http.Client] that sends requests through c. Redirects are followed by the returned client,
// so set CheckRedirect and Jar on it rather than on c.HTTPClient (a Jar on both would see final-hop cookies twice). A
// response's Request is the request the returned client sent (for a relative URL, unresolved against BaseURL), as with
// [http.Transport]. Its Timeout is c.Timeout, so that bounds the whole redirect chain, as it bounds a call through c,
// rather than each hop, which the RoundTripper sends as a call of its own. With a Timeout, [http.Client] sends a copy
// of each request, so a response's Request is that copy, as with [http.Transport]; set Timeout to 0 to have the
// requests themselves, each hop then bounded by c.Timeout alone. When retries end on a response the returned client
// fails with a *RetryError, unless c has WithRoundTripperLastResponse (see RoundTripper).
func (c *Client) StandardClient() *http.Client {
	return &http.Client{Transport: &RoundTripper{Client: c}, Timeout: c.Timeout}
}
