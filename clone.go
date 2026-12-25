package resilient

import (
	"net/http"
	"reflect"
	"slices"
)

// Clone returns a copy of c with opts applied, as New applies them. It carries everything c was configured with,
// including what New installed from WithTLSClientConfig, WithProxy, WithProxyURL, WithSSRFGuard and WithETagCache, and a configuration error
// that makes every request fail, such as an invalid WithProxyURL. Use it in place of copying fields, which can't carry
// that state: orig.Clone(WithSSRFGuard()) is orig with an SSRF guard.
//
// Header, SensitiveHeaders, Middleware, IdempotencyKeys and the HTTPClient struct are copied, so changing them on
// either Client doesn't affect the other. Everything they and the other fields point to is shared: the HTTPClient's
// transport and its connections, Jar, CircuitBreaker, RateLimiter, RetryBudget, the cache, Logger and the Middleware
// functions, along with whatever state they keep. An option given to Clone replaces what c had: WithSSRFGuard replaces
// c's guard options unless it has WithSSRFKeepGuard, WithMiddleware appends to c's Middleware.
//
// When opts don't change the HTTPClient, the TLS config, the proxy, the guard or the cache (nor, with the cache, the Logger, which it
// logs with), the copy sends through c's transport. Otherwise the transport is built again:
//
//   - If c's HTTPClient still has the transport New installed, the copy starts from the transport New started from,
//     keeping changes made since to the HTTPClient's other fields, such as Timeout and Jar, and installs everything again
//     on it, as New would. So a guard given to Clone goes beneath c's cache, and c's proxy is kept.
//   - If opts set the HTTPClient, everything is installed on it, as New would.
//   - Otherwise, when c's HTTPClient or its transport was replaced after New or c wasn't made by New, only what opts set
//     is installed, on the transport the HTTPClient has. A guard needs an *[http.Transport] there: on anything else,
//     such as a wrapper, every request of the copy fails with ErrSSRFBlocked.
//
// A transport built again has connection pools of its own, and a cache transport built again has its own coalescing,
// stale-while-revalidate refreshes and PurgeCache bookkeeping, though it shares c's cache. So clone once and reuse the
// copy, rather than cloning for every request.
//
// Clone must not run while c's fields are being changed. It may run while c sends requests.
func (c *Client) Clone(opts ...Option) *Client {
	n := c.copyFields()

	var transport http.RoundTripper
	if n.HTTPClient != nil {
		transport = n.HTTPClient.Transport
	}

	fromNew := c.installedTransport != nil && transport != nil && sameTransport(transport, c.installedTransport)
	hc, tlsc, proxy, ssrf, etag, logger := n.HTTPClient, n.tls, n.proxy, n.ssrf, n.etag, n.Logger

	for _, opt := range opts {
		opt(n)
	}

	httpChanged := n.HTTPClient != hc || (hc != nil && transportChanged(transport, hc.Transport))
	configChanged := n.tls != tlsc || n.proxy != proxy || n.ssrf != ssrf || n.etag != etag || (n.etag != nil && n.Logger != logger)

	switch {
	case httpChanged:
		n.configErr, n.tlsErr = nil, nil
	case !configChanged:
		return n
	case fromNew:
		n.HTTPClient.Transport = c.baseTransport
		n.configErr, n.tlsErr = nil, nil
	default:
		// The replacement dropped what New installed: install only what opts set.
		n.keepOnlyChanged(tlsc, proxy, ssrf, etag)
	}

	n.install()

	return n
}

// copyFields returns a copy of c with its own HTTPClient struct, Header, SensitiveHeaders, Middleware and
// IdempotencyKeys, and no Middleware chains.
func (c *Client) copyFields() *Client {
	n := &Client{
		HTTPClient:               c.HTTPClient,
		Logger:                   c.Logger,
		RetryWaitMin:             c.RetryWaitMin,
		RetryWaitMax:             c.RetryWaitMax,
		RetryMax:                 c.RetryMax,
		RequestLogHook:           c.RequestLogHook,
		ResponseLogHook:          c.ResponseLogHook,
		CheckRetry:               c.CheckRetry,
		Backoff:                  c.Backoff,
		ErrorHandler:             c.ErrorHandler,
		PrepareRetry:             c.PrepareRetry,
		AttemptHook:              c.AttemptHook,
		RetryNonIdempotent:       c.RetryNonIdempotent,
		RetryRateLimited:         c.RetryRateLimited,
		RoundTripperLastResponse: c.RoundTripperLastResponse,
		RetryAfterMax:            c.RetryAfterMax,
		Timeout:                  c.Timeout,
		AttemptTimeout:           c.AttemptTimeout,
		RetryBudget:              c.RetryBudget,
		CircuitBreaker:           c.CircuitBreaker,
		RateLimiter:              c.RateLimiter,
		IdempotencyKeys:          c.IdempotencyKeys,
		BaseURL:                  c.BaseURL,
		Header:                   c.Header.Clone(),
		SensitiveHeaders:         slices.Clone(c.SensitiveHeaders),
		RedirectPolicy:           c.RedirectPolicy,
		MaxResponseBodySize:      c.MaxResponseBodySize,
		Middleware:               slices.Clone(c.Middleware),

		etag:               c.etag,
		ssrf:               c.ssrf,
		proxy:              c.proxy,
		tls:                c.tls,
		configErr:          c.configErr,
		tlsErr:             c.tlsErr,
		baseTransport:      c.baseTransport,
		installedTransport: c.installedTransport,
		// chainMu, chain and offlineChain start empty: the chains are built from n's Middleware.
	}

	if c.IdempotencyKeys != nil {
		k := *c.IdempotencyKeys
		k.Methods = slices.Clone(k.Methods)
		n.IdempotencyKeys = &k
	}

	if c.HTTPClient != nil {
		hc := *c.HTTPClient
		n.HTTPClient = &hc
	}

	return n
}

// keepOnlyChanged drops the configurations opts left as Clone found them, for install to install only the others.
func (c *Client) keepOnlyChanged(tlsc *tlsConfig, proxy *proxyConfig, ssrf *ssrfConfig, etag *etagConfig) {
	if c.tls == tlsc {
		c.tls = nil
	} else {
		c.tlsErr = nil
	}

	if c.proxy == proxy {
		c.proxy = nil
	} else {
		c.configErr = nil
	}

	if c.ssrf == ssrf {
		c.ssrf = nil
	} else if c.ssrf != nil {
		// The guard it would be added to went with the transport that was replaced.
		c.ssrf = &ssrfConfig{opts: c.ssrf.opts}
	}

	if c.etag == etag {
		c.etag = nil
	}
}

// sameTransport reports whether a and b are the same transport, without panicking on types == can't compare.
func sameTransport(a, b http.RoundTripper) bool {
	ta := reflect.TypeOf(a)
	return ta == reflect.TypeOf(b) && ta != nil && ta.Comparable() && a == b
}

// transportChanged reports whether an option replaced transport, the copied HTTPClient's, with now. Transports ==
// can't compare, such as a RoundTripFunc, count as unchanged unless their type changed.
func transportChanged(transport, now http.RoundTripper) bool {
	t := reflect.TypeOf(transport)
	if t != reflect.TypeOf(now) {
		return true
	}

	return t != nil && t.Comparable() && transport != now
}
