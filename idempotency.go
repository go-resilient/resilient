package resilient

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// IdempotencyKeys configures automatic idempotency keys (see WithIdempotencyKeys). Zero-value fields use the defaults.
type IdempotencyKeys struct {
	// Header is the header carrying the key. Default "Idempotency-Key".
	Header string

	// Methods are the request methods that get a key, case-insensitive. Default POST and PATCH.
	Methods []string

	// Generate returns the key for a request; "" leaves that request without one. Default NewIdempotencyKey.
	Generate func(req *http.Request) string
}

// WithIdempotencyKeys makes Do add an idempotency key header to requests whose method is in cfg.Methods and that don't
// already carry one. The same key is sent on every attempt of a Do call, so the server can recognise retries, and a
// request with a key counts as safe to retry (see Client.RetryNonIdempotent). The caller's Request is not modified; the
// key used is on resp.Request.Header (except through StandardClient, whose responses carry the caller's request).
func WithIdempotencyKeys(cfg IdempotencyKeys) Option {
	cfg.Methods = slices.Clone(cfg.Methods)
	return func(c *Client) { c.IdempotencyKeys = &cfg }
}

// NewIdempotencyKey returns a random (version 4) UUID.
func NewIdempotencyKey() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40 // version 4.
	b[8] = b[8]&0x3f | 0x80 // RFC 9562 variant.

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (k *IdempotencyKeys) header() string {
	if k.Header == "" {
		return defaultIdempotencyHeader
	}

	return k.Header
}

func (k *IdempotencyKeys) appliesTo(method string) bool {
	methods := k.Methods
	if len(methods) == 0 {
		methods = []string{http.MethodPost, http.MethodPatch}
	}

	return slices.ContainsFunc(methods, func(m string) bool { return strings.EqualFold(m, method) })
}

func (k *IdempotencyKeys) generate(req *http.Request) string {
	if k.Generate == nil {
		return NewIdempotencyKey()
	}

	return k.Generate(req)
}

func (c *Client) withIdempotencyKey(req *Request) *Request {
	k := c.IdempotencyKeys
	if k == nil || !k.appliesTo(req.Method) || req.Header.Get(k.header()) != "" {
		return req
	}

	key := k.generate(req.Request)
	if key == "" {
		return req
	}

	r := *req.Request

	r.Header = req.Header.Clone()
	if r.Header == nil {
		r.Header = http.Header{}
	}

	r.Header.Set(k.header(), key)

	return req.with(&r)
}
