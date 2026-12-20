package resilient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedirectToAnotherPortWithholdsCredentials(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": redirectTo("http://a.test:8081/obj", 302)})
			c := bearerClient(m, tokSource())
			req := newReq(t, "http://a.test/start")
			sendOK(t, p.get, c, req)
			wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Bearer tok", "a.test:8081/obj Authorization=")
		})
	}
}

func TestRedirectStripIsStickyAfterPortChange(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{
				"a.test/start":    redirectTo("http://a.test:8081/hop", 302),
				"a.test:8081/hop": redirectTo("http://a.test/back", 302),
			})
			req := newReq(t, "http://a.test/start")
			req.Header.Set("Authorization", "Basic x")
			sendOK(t, p.get, m.client(), req)
			wantTrail(t, m.take(), "Authorization", "a.test/start Authorization=Basic x", "a.test:8081/hop Authorization=", "a.test/back Authorization=")
		})
	}
}

func TestRedirectDowngradeWithholdsCredentials(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			var cleartext atomic.Value

			plain := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				cleartext.Store("auth=" + r.Header.Get("Authorization") + " key=" + r.Header.Get("X-Api-Key"))
			}))
			t.Cleanup(plain.Close)
			secure := httptest.NewTLSServer(http.RedirectHandler(plain.URL, http.StatusFound))
			t.Cleanup(secure.Close)
			c := fastClient(WithHTTPClient(secure.Client()), WithMiddleware(BearerAuth(tokSource())), WithHeader("X-Api-Key", "KEY"))
			sendOK(t, p.get, c, newReq(t, secure.URL))
			assert.Equal(t, "auth= key=", cleartext.Load())
		})
	}
}

func TestMayCopyCredentialsSchemeAndPort(t *testing.T) {
	testCases := []struct {
		initial, dest string
		want          bool
	}{
		{"https://a.test/", "http://a.test/", false},
		{"https://a.test/", "http://a.test:443/", false},
		{"http://a.test/", "https://a.test/", true},
		{"http://a.test:8080/", "https://a.test:8443/", false},
		{"http://a.test/", "https://a.test:8443/", false},
		{"http://a.test/", "http://a.test:8081/", false},
		{"https://a.test/", "https://a.test:8443/", false},
		{"https://a.test:443/", "https://a.test/", true},
		{"http://a.test:80/", "http://a.test/", true},
		{"https://a.test:8443/", "https://a.test:8443/x", true},
		{"https://a.test/", "https://api.a.test/", true},
		{"https://a.test/", "http://api.a.test/", false},
		{"https://a.test/", "https://api.a.test:8443/", false},
		{"HTTPS://a.test/", "https://a.test/", true},
	}
	c := &Client{}

	for _, tc := range testCases {
		t.Run(tc.initial+" to "+tc.dest, func(t *testing.T) {
			assert.Equal(t, tc.want, c.mayCopyCredentials(mustParseURL(t, tc.initial), mustParseURL(t, tc.dest)))
		})
	}
}

func TestRedirectCrossDomainStripsAPIKeyHeaders(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": redirectTo("http://b.test/obj", 302)})
			req := newReq(t, "http://a.test/start")
			req.Header.Set("Api-Key", "caller")
			req.Header["x-auth-token"] = []string{"raw-spelling"}
			req.Header.Set("X-Trace", "kept")
			sendOK(t, p.get, m.client(WithHeader("X-Api-Key", "default")), req)

			hops := m.take()
			for _, key := range []string{"X-Api-Key", "Api-Key", "X-Auth-Token"} {
				assert.NotEmpty(t, hops[0].Header.Get(key), "first hop should carry %s", key)
				assert.Empty(t, hops[1].Header.Get(key), "b.test must not get %s", key)
			}

			assert.Equal(t, "kept", hops[1].Header.Get("X-Trace"), "other headers still follow")
		})
	}
}

func TestWithSensitiveHeadersAddsNames(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": redirectTo("http://b.test/obj", 302)})
			req := newReq(t, "http://a.test/start")
			req.Header.Set("X-Tenant-Secret", "caller")
			sendOK(t, p.get, m.client(WithSensitiveHeaders("x-tenant-secret", "x-other"), WithHeader("X-Other", "default")), req)
			hops := m.take()
			assert.Equal(t, "caller", hops[0].Header.Get("X-Tenant-Secret"))
			assert.Equal(t, "default", hops[0].Header.Get("X-Other"))
			assert.Empty(t, hops[1].Header.Get("X-Tenant-Secret"))
			assert.Empty(t, hops[1].Header.Get("X-Other"))
		})
	}
}

func TestRedirectReferer(t *testing.T) {
	const from = "http://a.test/start?access_token=SECRET"

	testCases := []struct {
		name, dest string
		want       string
	}{
		{"same origin keeps it", "http://a.test/obj", from},
		{"subdomain drops it", "http://api.a.test/obj", ""},
		{"other domain drops it", "http://b.test/obj", ""},
		{"other port drops it", "http://a.test:8081/obj", ""},
	}
	for _, p := range redirectPaths {
		for _, tc := range testCases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": redirectTo(tc.dest, 302)})
				sendOK(t, p.get, m.client(), newReq(t, from))
				assert.Equal(t, tc.want, m.take()[1].Header.Get("Referer"))
			})
		}
	}
}

func TestRedirectPolicyBlocksWithoutRetry(t *testing.T) {
	refused := errors.New("not that host")

	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{
				"a.test/start": redirectTo("http://a.test/next", 302),
				"a.test/next":  redirectTo("http://internal.test/secret", 302),
			})

			var chain []string

			policy := func(req *http.Request, via []*http.Request) error {
				chain = append(chain, req.URL.Host+"<-"+via[len(via)-1].URL.Host)
				if req.URL.Host == "internal.test" {
					return refused
				}

				return nil
			}

			resp, err := p.get(m.client(WithRetryMax(3), WithRedirectPolicy(policy)), newReq(t, "http://a.test/start"))
			if resp != nil {
				resp.Body.Close()
			}

			require.ErrorIs(t, err, ErrRedirectBlocked)
			require.ErrorIs(t, err, refused)

			taken := m.take()
			paths := make([]string, 0, len(taken))

			for _, h := range taken {
				paths = append(paths, h.Host+h.Path)
			}

			assert.Equal(t, []string{"a.test/start", "a.test/next"}, paths, "no retry, and nothing sent to the refused host")
			assert.Equal(t, []string{"a.test<-a.test", "internal.test<-a.test"}, chain)
		})
	}
}

func TestDenyPrivateRedirects(t *testing.T) {
	testCases := []struct {
		url     string
		blocked bool
	}{
		{"http://127.0.0.1/", true},
		{"http://127.0.0.1:8080/x", true},
		{"http://[::1]/", true},
		{"http://10.1.2.3/", true},
		{"http://172.16.0.1/", true},
		{"http://192.168.1.1/", true},
		{"http://169.254.169.254/latest/meta-data", true},
		{"http://[fe80::1]/", true},
		{"http://[fd00::1]/", true},
		{"http://100.64.0.1/", true},
		{"http://0.0.0.0/", true},
		{"http://[::ffff:10.0.0.1]/", true},
		{"http://[::ffff:100.64.0.1]/", true},
		{"http://localhost/", true},
		{"http://93.184.216.34/", false},
		{"http://[2606:2800:220:1::1]/", false},
	}
	for _, tc := range testCases {
		t.Run(tc.url, func(t *testing.T) {
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tc.url, nil)
			require.NoError(t, err)

			got := DenyPrivateRedirects(req, nil)
			if tc.blocked {
				assert.Error(t, got)
			} else {
				assert.NoError(t, got)
			}
		})
	}
}

func TestDenyPrivateRedirectsAllowsPrivateFirstRequest(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			var internal atomic.Int32

			mux := http.NewServeMux()
			mux.HandleFunc("/internal", func(http.ResponseWriter, *http.Request) { internal.Add(1) })
			mux.Handle("/start", http.RedirectHandler("/internal", http.StatusFound))
			mux.HandleFunc("/direct", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			c := fastClient(WithRedirectPolicy(DenyPrivateRedirects))

			sendOK(t, p.get, c, newReq(t, srv.URL+"/direct"))

			resp, err := p.get(c, newReq(t, srv.URL+"/start"))
			if resp != nil {
				resp.Body.Close()
			}

			require.ErrorIs(t, err, ErrRedirectBlocked)
			assert.Zero(t, internal.Load(), "the private target must not be requested")
		})
	}
}

func TestDoKeepsCallerCheckRedirectAndClient(t *testing.T) {
	m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": redirectTo("http://a.test/obj", 302)})
	stop := errors.New("caller says stop")
	m.hc.CheckRedirect = func(*http.Request, []*http.Request) error { return stop }
	c := m.client(WithRetryMax(0))
	before := c.HTTPClient

	resp, err := c.Get("http://a.test/start")
	if resp != nil {
		resp.Body.Close()
	}

	require.ErrorIs(t, err, stop)
	assert.NotErrorIs(t, err, ErrRedirectBlocked, "the caller's own CheckRedirect is not the policy")
	assert.Same(t, before, c.HTTPClient)
	require.Error(t, m.hc.CheckRedirect(nil, nil), "the caller's client must keep its own CheckRedirect")
}

func TestDoStillStopsAfterTenRedirects(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "/again", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	resp, err := fastClient(WithRetryMax(3)).Get(srv.URL)
	if resp != nil {
		resp.Body.Close()
	}

	require.ErrorContains(t, err, "stopped after 10 redirects")
	assert.Equal(t, int32(10), hits.Load(), "the limit is permanent, so it is not retried")
}

func newReq(t *testing.T, url string) *Request {
	t.Helper()

	req, err := NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)

	return req
}

func sendOK(t *testing.T, get func(*Client, *Request) (*http.Response, error), c *Client, req *Request) {
	t.Helper()

	resp, err := get(c, req)
	require.NoError(t, err)
	readAndClose(t, resp)
}
