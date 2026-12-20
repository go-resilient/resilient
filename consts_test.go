package resilient

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const hostA = "http://a.test"

const lastMod = "Mon, 02 Jan 2023 00:00:00 GMT"

const publicIP = "93.184.216.34"

const testHeader = "X-Test"

const testContentType = "text/plain"

const timingSlack = 150 * time.Millisecond

var soundnessPaths = []string{"/a", "/b", "/c", "/va", "/vb", "/d", "/e"}

var soundnessHeaders = [][]string{
	nil, {HeaderAccept, "application/json"}, {HeaderAccept, "text/xml"}, {"Accept-Language", "de"},
	{"Accept-Language", "fr"}, {HeaderAuthorization, "Bearer x"},
}

var errBoom = errors.New("boom")

var (
	anonDoc  = identityDoc{"anonymous page", time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)}
	aliceDoc = identityDoc{"alice's private data", time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)}
	bobDoc   = identityDoc{"bob's private data", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
)

var apmHeaders = []string{
	"Newrelic", "Elastic-Apm-Traceparent", "Request-Id", "X-Dynatrace", "Singularityheader",
	"X-Honeycomb-Trace", "X-Instana-T", "X-Instana-S", "X-Instana-L", "Ot-Tracer-Spanid",
	"Ot-Tracer-Traceid", "Ot-Baggage-Tenant", "Uberctx-Tenant", "Jaeger-Debug-Id",
	"X-Ot-Span-Context", "Grpc-Trace-Bin", "X-Trace-Id", "X-Span-Id",
}

var contextCalls = []contextCall{
	{"Get", http.MethodGet, "", "", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.GetWithContext(ctx, u)
	}},
	{"Head", http.MethodHead, "", "", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.HeadWithContext(ctx, u)
	}},
	{"Post", http.MethodPost, "p", "text/plain", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.PostWithContext(ctx, u, "text/plain", strings.NewReader("p"))
	}},
	{"PostForm", http.MethodPost, "k=v", "application/x-www-form-urlencoded", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.PostFormWithContext(ctx, u, url.Values{"k": {"v"}})
	}},
	{"Put", http.MethodPut, "u", "text/plain", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.PutWithContext(ctx, u, "text/plain", strings.NewReader("u"))
	}},
	{"Patch", http.MethodPatch, "q", "text/plain", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.PatchWithContext(ctx, u, "text/plain", strings.NewReader("q"))
	}},
	{"Delete", http.MethodDelete, "", "", func(c *Client, ctx context.Context, u string) (*http.Response, error) {
		return c.DeleteWithContext(ctx, u)
	}},
}

var netHTTPDefaultTransport = http.DefaultTransport

var hostSpellings = []struct {
	name        string
	first, then string
}{
	{"https default port", "https://example.com:443/", "https://example.com/"},
	{"http default port", "http://example.com:80/", "http://example.com/"},
	{"case", "HTTPS://Example.COM/", "https://example.com/"},
	{"ipv6 default port", "https://[::1]:443/", "https://[::1]/"},
}

const hostileHeaderLimit = 2 * time.Second

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

var errQuotaUsed = errors.New("test quota used up")

var redirectPaths = []struct {
	name string
	get  func(c *Client, req *Request) (*http.Response, error)
}{
	{"Do", func(c *Client, req *Request) (*http.Response, error) { return c.DoRequest(req) }},
	{"StandardClient", func(c *Client, req *Request) (*http.Response, error) { return c.StandardClient().Do(req.Request) }},
}

var loopback = netip.MustParsePrefix("127.0.0.0/8")
