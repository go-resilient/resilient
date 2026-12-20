package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIdempotencyKeyReusedAcrossRetries(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 1)
	resp, err := fastClient(WithIdempotencyKeys(IdempotencyKeys{})).Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)

	keys := seen()
	require.Len(t, keys, 2, "want the POST retried")
	require.Equal(t, keys[0], keys[1], "want the same key on the retry")
	require.Regexp(t, uuidV4, keys[0])
	assert.Equal(t, keys[0], resp.Request.Header.Get("Idempotency-Key"))
}

func TestIdempotencyKeyFreshPerCall(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 0)
	c := fastClient(WithIdempotencyKeys(IdempotencyKeys{}))
	req, err := NewRequest(http.MethodPost, srv.URL, "x")
	require.NoError(t, err)

	for range 2 {
		resp, err := c.DoRequest(req)
		require.NoError(t, err)
		readAndClose(t, resp)
	}

	keys := seen()
	require.Len(t, keys, 2)
	require.NotEmpty(t, keys[0])
	require.NotEqual(t, keys[0], keys[1], "want a different key for each Do")
	assert.Empty(t, req.Header.Get("Idempotency-Key"), "Do added the key to the caller's Request")
}

func TestIdempotencyKeyKeepsCallerKey(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 1)
	req, err := NewRequest(http.MethodPost, srv.URL, "x")
	require.NoError(t, err)
	req.Header.Set("Idempotency-Key", "mine")
	resp, err := fastClient(WithIdempotencyKeys(IdempotencyKeys{})).DoRequest(req)
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, []string{"mine", "mine"}, seen(), "want the caller's key on both attempts")
}

func TestIdempotencyKeyMethods(t *testing.T) {
	testCases := []struct {
		name            string
		config          IdempotencyKeys
		method          string
		expectedKeySent bool
	}{
		{name: "POST by default", config: IdempotencyKeys{}, method: http.MethodPost, expectedKeySent: true},
		{name: "PATCH by default", config: IdempotencyKeys{}, method: http.MethodPatch, expectedKeySent: true},
		{name: "GET never by default", config: IdempotencyKeys{}, method: http.MethodGet, expectedKeySent: false},
		{name: "PUT not by default", config: IdempotencyKeys{}, method: http.MethodPut, expectedKeySent: false},
		{
			name:            "custom methods",
			config:          IdempotencyKeys{Methods: []string{"PUT"}},
			method:          http.MethodPut,
			expectedKeySent: true,
		},
		{
			name:            "custom methods exclude POST",
			config:          IdempotencyKeys{Methods: []string{"PUT"}},
			method:          http.MethodPost,
			expectedKeySent: false,
		},
		{
			name:            "methods are case-insensitive",
			config:          IdempotencyKeys{Methods: []string{"post"}},
			method:          http.MethodPost,
			expectedKeySent: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, seen := keyServer(t, "Idempotency-Key", 0)
			req, err := NewRequest(tc.method, srv.URL, nil)
			require.NoError(t, err)
			resp, err := fastClient(WithIdempotencyKeys(tc.config)).DoRequest(req)
			require.NoError(t, err)
			readAndClose(t, resp)

			keys := seen()
			require.NotEmpty(t, keys)
			assert.Equal(t, tc.expectedKeySent, keys[0] != "", "key sent")
		})
	}
}

func TestIdempotencyKeyGenerateCanSkip(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 1)
	cfg := IdempotencyKeys{Generate: func(req *http.Request) string {
		if strings.HasSuffix(req.URL.Path, "/charge") {
			return "charge-key"
		}

		return ""
	}}
	c := fastClient(WithIdempotencyKeys(cfg))
	resp, err := c.Post(srv.URL+"/other", "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, []string{""}, seen(), "skipped request must get no key")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, "skipped request must not be retried")
	resp, err = c.Post(srv.URL+"/charge", "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)

	keys := seen()
	require.Len(t, keys, 2)
	require.Equal(t, "charge-key", keys[1], "want the generated key")
}

func TestIdempotencyKeyCustomHeaderAllowsRetry(t *testing.T) {
	srv, seen := keyServer(t, "X-Request-Key", 1)
	resp, err := fastClient(WithIdempotencyKeys(IdempotencyKeys{Header: "X-Request-Key"})).Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)

	keys := seen()
	require.Len(t, keys, 2, "want a retry")
	require.NotEmpty(t, keys[0], "want the custom header")
	require.Equal(t, keys[0], keys[1])
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestIdempotencyKeyStandardClient(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 1)
	std := fastClient(WithIdempotencyKeys(IdempotencyKeys{})).StandardClient()
	resp, err := std.Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)

	keys := seen()
	require.Len(t, keys, 2, "want the POST retried")
	require.NotEmpty(t, keys[0])
	require.Equal(t, keys[0], keys[1], "want one key across attempts")
}

func TestIdempotencyKeysDisabledByDefault(t *testing.T) {
	srv, seen := keyServer(t, "Idempotency-Key", 1)
	resp, err := fastClient().Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err)
	readAndClose(t, resp)
	require.Equal(t, []string{""}, seen(), "keys must be opt-in")
}

func TestNewIdempotencyKey(t *testing.T) {
	seen := map[string]bool{}

	for range 1000 {
		k := NewIdempotencyKey()
		require.Regexp(t, uuidV4, k)
		require.NotContains(t, seen, k, "duplicate key")
		seen[k] = true
	}
}

func keyServer(t *testing.T, header string, failures int32) (*httptest.Server, func() []string) {
	t.Helper()

	var (
		mu   sync.Mutex
		seen []string
		hits atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)

		mu.Lock()

		seen = append(seen, r.Header.Get(header))
		mu.Unlock()

		if hits.Add(1) <= failures {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)

	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()

		return slices.Clone(seen)
	}
}
