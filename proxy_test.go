package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWithProxy(t *testing.T) {
	proxy, _, target := proxyServer(t)
	for name, opt := range map[string]Option{
		"func":             WithProxy(http.ProxyURL(proxy)),
		"URL":              WithProxyURL(proxy.String()),
		"URL, no scheme":   WithProxyURL(proxy.Host),
		"last option wins": func(c *Client) { WithProxyURL("::bad")(c); WithProxyURL(proxy.String())(c) },
	} {
		t.Run(name, func(t *testing.T) {
			target.Store("")
			getOK(t, fastClient(opt).Get, "http://"+publicIP+"/x")
			assert.Equal(t, "http://"+publicIP+"/x", target.Load())
		})
	}
}

func TestWithProxyAppliesToCallersTransport(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	tr := &http.Transport{}
	hc := &http.Client{Transport: tr}
	getOK(t, fastClient(WithProxy(http.ProxyURL(proxy)), WithHTTPClient(hc)).Get, "http://"+publicIP+"/")
	getOK(t, fastClient(WithHTTPClient(hc), WithProxy(http.ProxyURL(proxy))).Get, "http://"+publicIP+"/")
	assert.Equal(t, int32(2), hits.Load(), "proxy hits")
	assert.Same(t, tr, hc.Transport, "the caller's client was changed")
	assert.Nil(t, tr.Proxy, "the caller's transport was changed")
}

func TestWithProxyNilDisablesProxies(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	srv, _ := hitServer(t)
	hc := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}
	getOK(t, fastClient(WithHTTPClient(hc), WithProxy(nil)).Get, srv.URL)
	assert.Zero(t, hits.Load(), "proxy hits")
}

func TestProxyKeptWithoutWithProxy(t *testing.T) {
	proxy, hits, _ := proxyServer(t)
	hc := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}
	getOK(t, fastClient(WithHTTPClient(hc)).Get, "http://"+publicIP+"/")
	assert.Equal(t, int32(1), hits.Load(), "proxy hits")
}

func TestWithProxyKeepsHTTP2(t *testing.T) {
	c := New(WithHTTPClient(&http.Client{Transport: &http.Transport{}}), WithProxy(nil))
	assert.True(t, c.HTTPClient.Transport.(*http.Transport).ForceAttemptHTTP2)
}

func TestWithProxyMisconfigured(t *testing.T) {
	var used atomic.Int32

	rt := RoundTripFunc(func(*http.Request) (*http.Response, error) {
		used.Add(1)
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})
	for name, opts := range map[string][]Option{
		"empty":         {WithProxyURL("")},
		"no host":       {WithProxyURL("http://")},
		"scheme":        {WithProxyURL("ftp://user:hunter2@proxy.example")},
		"unparsable":    {WithProxyURL("http://user:hunter2@proxy.example:port")},
		"not Transport": {WithProxy(nil), WithHTTPClient(&http.Client{Transport: rt})},
	} {
		t.Run(name, func(t *testing.T) {
			c := fastClient(opts...)
			_, err := c.Get("http://" + publicIP)
			require.ErrorContains(t, err, "client: ")
			require.ErrorContains(t, err, "proxy")
			assert.NotContains(t, err.Error(), "hunter2")

			var rerr *RetryError
			assert.NotErrorAs(t, err, &rerr, "a bad configuration must not be retried")
			_, err = c.StandardClient().Get("http://" + publicIP)
			require.ErrorContains(t, err, "proxy")
		})
	}

	assert.Zero(t, used.Load(), "a request was sent without the configured proxy")
}

func TestProxyFromEnvironment(t *testing.T) {
	if os.Getenv("ENV_PROXY_CHILD") == "1" {
		public := "http://" + publicIP + "/"
		getOK(t, New().Get, public)
		getOK(t, New(WithHTTPClient(&http.Client{Transport: &http.Transport{}}), WithProxy(http.ProxyFromEnvironment)).Get, public)
		guarded := New(WithSSRFGuard())
		getOK(t, guarded.Get, public)

		for _, u := range []string{"http://169.254.169.254/", "http://127.0.0.1/", "http://10.0.0.1/"} {
			_, err := guarded.Get(u)
			require.ErrorIs(t, err, ErrSSRFBlocked, u)
		}

		return
	}

	proxy, hits, _ := proxyServer(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestProxyFromEnvironment$")

	for _, kv := range os.Environ() {
		switch k, _, _ := strings.Cut(kv, "="); strings.ToUpper(k) {
		case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "REQUEST_METHOD":
		default:
			cmd.Env = append(cmd.Env, kv)
		}
	}

	cmd.Env = append(cmd.Env, "ENV_PROXY_CHILD=1", "HTTP_PROXY="+proxy.String(), "NO_PROXY=10.0.0.1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	assert.Equal(t, int32(3), hits.Load(), "proxy hits")
}

func proxyServer(t *testing.T) (*url.URL, *atomic.Int32, *atomic.Value) {
	t.Helper()

	var (
		hits   atomic.Int32
		target atomic.Value
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		target.Store(r.RequestURI)

		if r.Method == http.MethodConnect {
			w.WriteHeader(http.StatusBadGateway)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)

	return u, &hits, &target
}
