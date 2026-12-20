package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBaseURLResolution(t *testing.T) {
	srv := echoServer(t)
	other := echoServer(t)
	srvHost := strings.TrimPrefix(srv.URL, "http://")
	otherHost := strings.TrimPrefix(other.URL, "http://")

	testCases := []struct {
		name            string
		baseURL         string
		ref             string
		expectedRequest string
		expectedHost    string
	}{
		{
			name: "relative path", baseURL: srv.URL + "/v1", ref: "users/1",
			expectedRequest: "GET /v1/users/1", expectedHost: srvHost,
		},
		{
			name: "query only", baseURL: srv.URL + "/v1", ref: "?q=1",
			expectedRequest: "GET /v1/?q=1", expectedHost: srvHost,
		},
		{
			name: "absolute path", baseURL: srv.URL + "/v1", ref: "/users",
			expectedRequest: "GET /users", expectedHost: srvHost,
		},
		{
			name: "absolute URL", baseURL: srv.URL + "/v1", ref: other.URL + "/abs",
			expectedRequest: "GET /abs", expectedHost: otherHost,
		},
		{
			name: "query and fragment", baseURL: srv.URL + "/v1", ref: "users/1?page=2#ab",
			expectedRequest: "GET /v1/users/1?page=2", expectedHost: srvHost,
		},
		{
			name: "slash base relative path", baseURL: srv.URL + "/v1/", ref: "users/1",
			expectedRequest: "GET /v1/users/1", expectedHost: srvHost,
		},
		{
			name: "slash base query only", baseURL: srv.URL + "/v1/", ref: "?q=1",
			expectedRequest: "GET /v1/?q=1", expectedHost: srvHost,
		},
		{
			name: "slash base absolute path", baseURL: srv.URL + "/v1/", ref: "/users",
			expectedRequest: "GET /users", expectedHost: srvHost,
		},
		{
			name: "slash base absolute URL", baseURL: srv.URL + "/v1/", ref: other.URL + "/abs",
			expectedRequest: "GET /abs", expectedHost: otherHost,
		},
		{
			name: "slash base query and fragment", baseURL: srv.URL + "/v1/", ref: "users/1?page=2#ab",
			expectedRequest: "GET /v1/users/1?page=2", expectedHost: srvHost,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := fastClient(WithBaseURL(tc.baseURL)).Get(tc.ref)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedRequest, readAndClose(t, resp))
			assert.Equal(t, tc.expectedHost, resp.Header.Get("Echo-Host"))
		})
	}
}

func TestBaseURLLeavesCallerRequestAlone(t *testing.T) {
	srv := echoServer(t)
	c := fastClient(WithBaseURL(srv.URL+"/v1"), WithHeader("X-Default", "d"))
	req, err := NewRequest(http.MethodGet, "users/1", nil)
	require.NoError(t, err)
	resp, err := c.DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, "users/1", req.URL.String(), "caller's request URL modified")
	require.Empty(t, req.Header.Get("X-Default"), "caller's request headers modified")
}

func TestBaseURLInvalid(t *testing.T) {
	testCases := []struct {
		name    string
		baseURL string
	}{
		{name: "unparseable", baseURL: "://bad"},
		{name: "relative", baseURL: "v1/relative"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := fastClient(WithBaseURL(tc.baseURL)).Get("users")
			assert.ErrorContains(t, err, "BaseURL")
		})
	}
}

func TestBaseURLInRetryError(t *testing.T) {
	srv, _ := failThenOK(t, 100, http.StatusInternalServerError)
	_, err := fastClient(WithBaseURL(srv.URL), WithRetryMax(0)).Get("things")

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	require.Equal(t, srv.URL+"/things", rerr.URL)
}

func TestDefaultHeaders(t *testing.T) {
	srv := echoServer(t)
	shared := http.Header{"X-Shared": {"s"}}
	c := fastClient(
		WithHeader("X-A", "1"),
		WithHeader("x-a", "2"),
		WithHeaders(shared),
		WithHeader("X-Shared", "t"),
		WithHeaders(http.Header{"X-B": {"default"}}),
		WithUserAgent("myapp/1.0"),
	)
	req, err := NewRequest(http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	req.Header.Set("X-B", "mine")
	resp, err := c.DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	h := resp.Header
	assert.Equal(t, []string{"1", "2"}, h.Values("Echo-X-A"))
	assert.Equal(t, []string{"mine"}, h.Values("Echo-X-B"), "want the request's own value only")
	assert.Equal(t, "myapp/1.0", h.Get("Echo-User-Agent"))
	assert.Len(t, h.Values("Echo-X-Shared"), 2)
	assert.Len(t, shared.Values("X-Shared"), 1, "WithHeaders modified the caller's header map")
}

func TestDefaultHeadersThroughStandardClient(t *testing.T) {
	srv := echoServer(t)
	resp, err := fastClient(WithUserAgent("myapp/1.0")).StandardClient().Get(srv.URL)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, "myapp/1.0", resp.Header.Get("Echo-User-Agent"))
}

func TestPutPatchDelete(t *testing.T) {
	srv := echoServer(t)
	c := fastClient()

	testCases := []struct {
		name                string
		call                func() (*http.Response, error)
		expectedRequest     string
		expectedBody        string
		expectedContentType string
	}{
		{
			name: "PUT",
			call: func() (*http.Response, error) {
				return c.Put(srv.URL+"/p", "text/plain", strings.NewReader("put-body"))
			},
			expectedRequest:     "PUT /p",
			expectedBody:        "put-body",
			expectedContentType: "text/plain",
		},
		{
			name: "PATCH",
			call: func() (*http.Response, error) {
				return c.Patch(srv.URL+"/p", "application/x", strings.NewReader("patch-body"))
			},
			expectedRequest:     "PATCH /p",
			expectedBody:        "patch-body",
			expectedContentType: "application/x",
		},
		{
			name:            "DELETE",
			call:            func() (*http.Response, error) { return c.Delete(srv.URL + "/p") },
			expectedRequest: "DELETE /p",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := tc.call()
			require.NoError(t, err)
			assert.Equal(t, tc.expectedRequest, readAndClose(t, resp))
			assert.Equal(t, tc.expectedBody, resp.Header.Get("Echo-Body"))
			assert.Equal(t, tc.expectedContentType, resp.Header.Get("Echo-Content-Type"))
		})
	}
}

func TestPutRetriedPatchNot(t *testing.T) {
	testCases := []struct {
		name         string
		call         func(c *Client, url string) (*http.Response, error)
		expectedHits int32
	}{
		{
			name:         "PUT",
			call:         func(c *Client, url string) (*http.Response, error) { return c.Put(url, "", strings.NewReader("x")) },
			expectedHits: 2,
		},
		{
			name:         "PATCH",
			call:         func(c *Client, url string) (*http.Response, error) { return c.Patch(url, "", strings.NewReader("x")) },
			expectedHits: 1,
		},
		{
			name:         "DELETE",
			call:         func(c *Client, url string) (*http.Response, error) { return c.Delete(url) },
			expectedHits: 2,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if hits.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			t.Cleanup(srv.Close)
			resp, err := tc.call(fastClient(), srv.URL)
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, tc.expectedHits, hits.Load())
		})
	}
}

func TestBaseURLThroughStandardClient(t *testing.T) {
	srv := echoServer(t)
	resp, err := fastClient(WithBaseURL(srv.URL + "/v1")).StandardClient().Get("users/1")
	require.NoError(t, err)
	require.Equal(t, "GET /v1/users/1", readAndClose(t, resp))
}

func TestBaseURLKeepsCallerHost(t *testing.T) {
	srv := echoServer(t)
	req, err := NewRequest(http.MethodGet, "users/1", nil)
	require.NoError(t, err)

	req.Host = "virtual.example"
	resp, err := fastClient(WithBaseURL(srv.URL)).DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, "virtual.example", resp.Header.Get("Echo-Host"), "the caller's Host was discarded")
}

func echoServer(t *testing.T) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k, vs := range r.Header {
			for _, v := range vs {
				w.Header().Add("Echo-"+k, v)
			}
		}

		w.Header().Set("Echo-Host", r.Host)
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("Echo-Body", string(b))
		_, _ = io.WriteString(w, r.Method+" "+r.URL.RequestURI())
	}))
	t.Cleanup(srv.Close)

	return srv
}
