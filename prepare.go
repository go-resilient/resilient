package resilient

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// WithBaseURL sets Client.BaseURL.
func WithBaseURL(raw string) Option { return func(c *Client) { c.BaseURL = raw } }

// WithHeader adds a default header value (see Client.Header).
func WithHeader(key, value string) Option {
	return func(c *Client) {
		c.Header = cloneHeader(c.Header)
		c.Header.Add(key, value)
	}
}

// WithHeaders adds every value in h as a default header (see Client.Header).
func WithHeaders(h http.Header) Option {
	return func(c *Client) {
		c.Header = cloneHeader(c.Header)

		for k, vs := range h {
			for _, v := range vs {
				c.Header.Add(k, v)
			}
		}
	}
}

// WithUserAgent sets the default User-Agent header.
func WithUserAgent(ua string) Option {
	return func(c *Client) {
		c.Header = cloneHeader(c.Header)
		c.Header.Set(HeaderUserAgent, ua)
	}
}

func cloneHeader(h http.Header) http.Header {
	if h == nil {
		return http.Header{}
	}

	return h.Clone()
}

func (c *Client) prepare(req *Request) (*Request, error) {
	if c.configErr != nil {
		return nil, c.configErr
	}

	if c.tlsErr != nil {
		return nil, c.tlsErr
	}

	resolve := c.BaseURL != "" && req.URL.Scheme == "" && req.URL.Host == ""
	if !resolve && len(c.Header) == 0 {
		return req, nil
	}

	r := *req.Request

	r.Header = cloneHeader(req.Header)
	if resolve {
		u, err := c.resolve(req.URL)
		if err != nil {
			return nil, err
		}

		r.URL = u
	}

	for k, vs := range c.Header {
		k = http.CanonicalHeaderKey(k)
		if req.bare && c.sensitiveHeader(k) {
			continue // net/http strips these from a hop to another domain.
		}

		if len(r.Header.Values(k)) == 0 {
			r.Header[k] = slices.Clone(vs)
		}
	}

	return req.with(&r), nil
}

func (c *Client) resolve(ref *url.URL) (*url.URL, error) {
	base, err := url.Parse(c.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("client: invalid BaseURL: %w", err)
	}

	if base.Scheme == "" || base.Host == "" {
		return nil, fmt.Errorf("client: BaseURL %q is not an absolute URL", c.BaseURL)
	}

	if !strings.HasSuffix(base.Path, "/") {
		base.Path += "/"
		if base.RawPath != "" {
			base.RawPath += "/"
		}
	}

	u := base.ResolveReference(ref)
	if base.RawQuery != "" && ref.RawQuery != "" {
		u.RawQuery = mergeQuery(ref.RawQuery, base.RawQuery)
	} else if base.RawQuery != "" {
		u.RawQuery = base.RawQuery // RFC 3986 drops it when ref has a path.
	}

	return u, nil
}

// mergeQuery appends to the request's raw query the parameters of the base's that the request doesn't set, keeping
// both as written.
func mergeQuery(reqQuery, baseQuery string) string {
	own, _ := url.ParseQuery(reqQuery)
	merged := reqQuery

	for pair := range strings.SplitSeq(baseQuery, "&") {
		key, _, _ := strings.Cut(pair, "=")
		if k, err := url.QueryUnescape(key); err == nil {
			key = k
		}

		if _, set := own[key]; pair != "" && !set {
			merged += "&" + pair
		}
	}

	return merged
}
