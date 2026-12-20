package resilient

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMayCopyCredentials(t *testing.T) {
	plain := New()
	based := New(WithBaseURL("http://a.test/v1"))
	badBase := New(WithBaseURL("::not a url"))

	testCases := []struct {
		name            string
		client          *Client
		initialURL      string
		destURL         string
		expectedMayCopy bool
	}{
		{name: "same host", client: plain, initialURL: "http://a.test/x", destURL: "http://a.test/y", expectedMayCopy: true},
		{name: "other port", client: plain, initialURL: "http://a.test/", destURL: "http://a.test:8080/", expectedMayCopy: false},
		{name: "other scheme", client: plain, initialURL: "http://a.test/", destURL: "https://a.test/", expectedMayCopy: true},
		{name: "case", client: plain, initialURL: "http://a.test/", destURL: "http://A.TEST/", expectedMayCopy: true},
		{name: "subdomain", client: plain, initialURL: "http://a.test/", destURL: "http://api.a.test/", expectedMayCopy: true},
		{name: "parent domain", client: plain, initialURL: "http://api.a.test/", destURL: "http://a.test/", expectedMayCopy: false},
		{name: "suffix without dot", client: plain, initialURL: "http://a.test/", destURL: "http://xa.test/", expectedMayCopy: false},
		{name: "other domain", client: plain, initialURL: "http://a.test/", destURL: "http://b.test/", expectedMayCopy: false},
		{name: "IPv6 same address", client: plain, initialURL: "http://[::1]:80/", destURL: "http://[::1]:80/x", expectedMayCopy: true},
		{name: "IPv6 same address other port", client: plain, initialURL: "http://[::1]:80/", destURL: "http://[::1]:81/", expectedMayCopy: false},
		{
			name:            "IPv6 zone ending in the domain",
			client:          plain,
			initialURL:      "http://a.test/",
			destURL:         "http://[fe80::1%25.a.test]/",
			expectedMayCopy: false,
		},
		{name: "IP to name", client: plain, initialURL: "http://127.0.0.1/", destURL: "http://localhost/", expectedMayCopy: false},
		{name: "non-ASCII equal", client: plain, initialURL: "http://bücher.test/", destURL: "http://BÜCHER.test/", expectedMayCopy: true},
		{
			name:            "non-ASCII subdomain fails closed",
			client:          plain,
			initialURL:      "http://bücher.test/",
			destURL:         "http://api.bücher.test/",
			expectedMayCopy: false,
		},
		{
			name:            "relative resolved to same host",
			client:          based,
			initialURL:      "users",
			destURL:         "http://a.test/v1/users/",
			expectedMayCopy: true,
		},
		{
			name:            "relative resolved to other host",
			client:          based,
			initialURL:      "users",
			destURL:         "http://b.test/",
			expectedMayCopy: false,
		},
		{name: "both relative", client: based, initialURL: "users", destURL: "/v1/users/", expectedMayCopy: true},
		{name: "unresolvable BaseURL", client: badBase, initialURL: "users", destURL: "http://a.test/", expectedMayCopy: false},
		{
			name:            "unresolvable BaseURL both relative",
			client:          badBase,
			initialURL:      "users",
			destURL:         "/other",
			expectedMayCopy: false,
		},
		{name: "relative without BaseURL", client: plain, initialURL: "users", destURL: "/other", expectedMayCopy: false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.client.mayCopyCredentials(mustParseURL(t, tc.initialURL), mustParseURL(t, tc.destURL))
			assert.Equal(t, tc.expectedMayCopy, got, "mayCopyCredentials(%q, %q)", tc.initialURL, tc.destURL)
		})
	}

	assert.False(t, plain.mayCopyCredentials(nil, mustParseURL(t, "http://a.test/")), "a nil URL must not match")
}

func TestBareRedirect(t *testing.T) {
	c := New()

	testCases := []struct {
		name         string
		urls         []string
		expectedBare bool
	}{
		{name: "first request", urls: []string{"http://b.test/"}, expectedBare: false},
		{name: "same host", urls: []string{"http://a.test/x", "http://a.test/y"}, expectedBare: false},
		{name: "subdomain", urls: []string{"http://a.test/", "http://api.a.test/"}, expectedBare: false},
		{
			name:         "sibling subdomains compare with the first",
			urls:         []string{"http://a.test/", "http://api.a.test/", "http://www.a.test/"},
			expectedBare: false,
		},
		{name: "other domain", urls: []string{"http://a.test/", "http://b.test/"}, expectedBare: true},
		{name: "parent of the first", urls: []string{"http://api.a.test/", "http://a.test/"}, expectedBare: true},
		{
			name:         "sticky once stripped",
			urls:         []string{"http://a.test/", "http://b.test/", "http://a.test/back"},
			expectedBare: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expectedBare, c.bareRedirect(hopChain(t, tc.urls...)), "bareRedirect(%q)", tc.urls)
		})
	}

	t.Run("broken chain fails closed", func(t *testing.T) {
		r := hopChain(t, "http://a.test/y")
		r.Response = &http.Response{}
		assert.True(t, c.bareRedirect(r), "a hop whose chain can't be walked must be bare")
	})
	t.Run("cycle terminates", func(t *testing.T) {
		r := hopChain(t, "http://a.test/")
		r.Response = &http.Response{Request: r}
		assert.True(t, c.bareRedirect(r), "a cyclic chain must be bare")
	})
}

func hopChain(t *testing.T, urls ...string) *http.Request {
	t.Helper()

	var prev *http.Request

	for _, u := range urls {
		r := &http.Request{URL: mustParseURL(t, u), Header: http.Header{}}
		if prev != nil {
			r.Response = &http.Response{Request: prev}
		}

		prev = r
	}

	return prev
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()

	u, err := url.Parse(raw)
	require.NoError(t, err, "url.Parse(%q)", raw)

	return u
}
