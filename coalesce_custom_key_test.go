package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCoalescingRespectsCustomCacheKey(t *testing.T) {
	h, _, arrived, release := gatedHandler(func(w http.ResponseWriter, r *http.Request, _ int32) {
		_, _ = io.WriteString(w, "data for "+r.Header.Get("X-Request-Id"))
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	t.Cleanup(release)

	key := func(req *http.Request) string { return DefaultCacheKey(req) + " " + req.Header.Get("X-Request-Id") }
	hc := &http.Client{Transport: NewCacheTransport(requestIDBelow{http.DefaultTransport}, NewMemoryCache(10),
		WithCoalescing(), WithCacheKeyFunc(key))}

	results := getConcurrently(t, hc, srv.URL, arrived, release, tenantCtx("alice"), tenantCtx("bob"))
	assert.Equal(t, "data for alice", results[0].body)
	assert.Equal(t, "data for bob", results[1].body)
}

type requestIDBelow struct{ next http.RoundTripper }

func (b requestIDBelow) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	if tenant, ok := req.Context().Value(tenantKey{}).(string); ok {
		r.Header.Set("X-Request-Id", tenant)
	}

	return b.next.RoundTrip(r)
}
