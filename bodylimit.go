package resilient

import (
	"context"
	"fmt"
	"io"
	"net/http"
)

// WithMaxResponseBodySize sets Client.MaxResponseBodySize. A response whose Content-Length is over it is drained, for at
// most 2s or until the request's deadline if that is sooner, and then closed, so the HTTPClient's bodies must allow
// Close during Read, as net/http's do.
func WithMaxResponseBodySize(n int64) Option {
	return func(c *Client) { c.MaxResponseBodySize = n }
}

// limitBody applies MaxResponseBodySize to resp. It does nothing to a body it has already limited (as Do does before a
// response handler runs), so it may be called again for the response Do returns. A response whose Content-Length is
// over the limit is drained, closed and replaced by nil and an error wrapping ErrBodyTooLarge; the drain is bounded as
// drainBodyBounded bounds it.
func (c *Client) limitBody(resp *http.Response) (*http.Response, error) {
	limit := c.MaxResponseBodySize
	if limit <= 0 || resp == nil || resp.Body == nil || resp.Body == http.NoBody || resp.StatusCode == http.StatusSwitchingProtocols {
		return resp, nil
	}

	if lb, ok := resp.Body.(*limitedBody); ok && lb.limit <= limit {
		return resp, nil
	}

	if resp.ContentLength > limit {
		ctx := context.Background()
		if resp.Request != nil {
			ctx = resp.Request.Context()
		}

		drainBodyBounded(ctx, resp.Body)

		return nil, fmt.Errorf("%w: Content-Length %d exceeds the limit of %d bytes", ErrBodyTooLarge, resp.ContentLength, limit)
	}

	resp.Body = &limitedBody{ReadCloser: resp.Body, remaining: limit, limit: limit}

	return resp, nil
}

type limitedBody struct {
	io.ReadCloser
	// -1 once the limit was exceeded.
	remaining int64

	limit int64
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.remaining < 0 {
		return 0, b.tooLarge()
	}

	if b.remaining < int64(len(p)) {
		p = p[:b.remaining+1] // one extra byte reveals whether the body is longer.
	}

	n, err := b.ReadCloser.Read(p)
	if int64(n) > b.remaining {
		n = int(b.remaining)
		b.remaining = -1

		return n, b.tooLarge()
	}

	b.remaining -= int64(n)

	return n, err
}

func (b *limitedBody) tooLarge() error {
	return fmt.Errorf("%w: exceeds the limit of %d bytes", ErrBodyTooLarge, b.limit)
}
