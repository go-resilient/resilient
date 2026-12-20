package resilient

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync/atomic"
)

// RoundTripFunc adapts a function to [http.RoundTripper].
type RoundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip implements [http.RoundTripper] by calling f.
func (f RoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// WithMiddleware appends to Client.Middleware. The first middleware is the outermost. nil entries are ignored.
func WithMiddleware(mw ...Middleware) Option {
	return func(c *Client) { c.Middleware = append(slices.Clone(c.Middleware), mw...) }
}

// AttemptFromContext returns the number of the attempt, 0 for the first, that a request with ctx belongs to, as
// AttemptInfo.Attempt numbers them. Middleware can call it with the request's context; ok is false for a context that
// isn't an attempt's.
func AttemptFromContext(ctx context.Context) (attempt int, ok bool) {
	attempt, ok = ctx.Value(attemptNumberKey{}).(int)
	return attempt, ok
}

func (c *Client) sendAttempt(httpClient *http.Client, req *http.Request, bare bool) (*http.Response, error) {
	if bare || len(c.Middleware) == 0 {
		return sendTerminal(httpClient, req)
	}

	return c.sendChain(c.middlewareChain(&c.chain, c.chainTerminal), httpClient, req)
}

// sendOffline sends req, an attempt the circuit breaker or the rate limiter refused, through Middleware to the cache
// beneath httpClient, which answers it from a stored entry or fails it (see cacheTransport.answerOffline). Its chain
// ends in offlineTerminal, not in httpClient, so nothing a middleware does to the request, such as sending it on with
// a context of its own, can take it past the cache.
func (c *Client) sendOffline(httpClient *http.Client, req *http.Request, bare bool) (*http.Response, error) {
	if bare || len(c.Middleware) == 0 {
		return answerOffline(httpClient, req)
	}

	return c.sendChain(c.middlewareChain(&c.offlineChain, c.offlineTerminal), httpClient, req)
}

func (c *Client) sendChain(chain http.RoundTripper, httpClient *http.Client, req *http.Request) (*http.Response, error) {
	req = req.WithContext(context.WithValue(req.Context(), attemptClientKey{}, httpClient))

	resp, err := chain.RoundTrip(req)
	if resp != nil && resp.Body == nil {
		// Middleware may answer without a body; give it one, as http.Client does, so callers can always close it.
		resp.Body = http.NoBody
	}

	return resp, err
}

type builtChain struct {
	first *Middleware
	n     int
	rt    http.RoundTripper
}

func (b *builtChain) builtFrom(mw []Middleware) bool {
	return b != nil && b.n == len(mw) && b.first == &mw[0]
}

// middlewareChain returns the chain of Middleware ending in terminal, cached in built until Middleware changes.
func (c *Client) middlewareChain(built *atomic.Pointer[builtChain], terminal RoundTripFunc) http.RoundTripper {
	mw := c.Middleware
	if b := built.Load(); b.builtFrom(mw) {
		return b.rt
	}

	c.chainMu.Lock()
	defer c.chainMu.Unlock()

	if b := built.Load(); b.builtFrom(mw) {
		return b.rt
	}

	var rt http.RoundTripper = terminal

	for i := len(mw) - 1; i >= 0; i-- {
		if mw[i] != nil {
			rt = mw[i](rt)
		}
	}

	built.Store(&builtChain{first: &mw[0], n: len(mw), rt: rt})

	return rt
}

// attemptHTTPClient returns the HTTPClient the attempt req belongs to: the one sendChain put in its context or, if a
// middleware replaced the context, the Client's.
func (c *Client) attemptHTTPClient(req *http.Request) *http.Client {
	if httpClient, _ := req.Context().Value(attemptClientKey{}).(*http.Client); httpClient != nil {
		return httpClient
	}

	return c.httpClient()
}

func (c *Client) chainTerminal(req *http.Request) (*http.Response, error) {
	return sendTerminal(c.attemptHTTPClient(req), req)
}

func (c *Client) offlineTerminal(req *http.Request) (*http.Response, error) {
	return answerOffline(c.attemptHTTPClient(req), req)
}

// answerOffline asks the cache that is httpClient's transport to answer req without the network; it never sends req.
// The cache sees req as httpClient would have sent it: with its Jar's cookies, added as [http.Client] adds them.
func answerOffline(httpClient *http.Client, req *http.Request) (*http.Response, error) {
	ct, ok := httpClient.Transport.(*cacheTransport)
	if !ok {
		closeBody(req)
		return nil, errNoOfflineAnswer
	}

	if httpClient.Jar != nil {
		cookieURL := req.URL
		if req.Host != "" {
			u := *req.URL
			u.Host = req.Host
			cookieURL = &u
		}

		if cookies := httpClient.Jar.Cookies(cookieURL); len(cookies) > 0 {
			req = req.Clone(req.Context())
			for _, cookie := range cookies {
				req.AddCookie(cookie)
			}
		}
	}

	return ct.answerOffline(req, attemptReportFrom(req.Context()))
}

func sendTerminal(httpClient *http.Client, req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		closeBody(req)
		return nil, fmt.Errorf("%w: %w", ErrRequestNotSent, err)
	}

	if httpClient.Jar != nil {
		// http.Client adds the Jar's cookies to the header of the request it is given: send a copy, so that a
		// middleware sending req again doesn't send (and key the cache on) every cookie twice.
		r := *req
		r.Header = req.Header.Clone()
		req = &r
	}

	return httpClient.Do(traceWrite(req))
}
