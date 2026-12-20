package resilient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPClientIsSatisfiedByBothClients(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, r.ParseForm())
		_, _ = io.WriteString(w, r.Method+" "+r.PostForm.Get("k"))
	}))
	defer srv.Close()

	use := func(t *testing.T, hc HTTPClient) {
		defer hc.CloseIdleConnections()

		resp, err := hc.Get(srv.URL)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, "GET ", string(body))

		resp, err = hc.Head(srv.URL)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, http.StatusOK, resp.StatusCode)

		resp, err = hc.Post(srv.URL, "application/x-www-form-urlencoded", strings.NewReader("k=p"))
		require.NoError(t, err)
		body, err = io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, "POST p", string(body))

		resp, err = hc.PostForm(srv.URL, url.Values{"k": {"v"}})
		require.NoError(t, err)
		body, err = io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, "POST v", string(body))
	}

	t.Run("standard", func(t *testing.T) { use(t, &http.Client{}) })
	t.Run("retrying", func(t *testing.T) { use(t, New()) })
	t.Run("standard from retrying", func(t *testing.T) { use(t, New().StandardClient()) })
}

func TestPostTakesAReaderAndClosesIt(t *testing.T) {
	var (
		mu  sync.Mutex
		got []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()
		defer mu.Unlock()

		got = append(got, string(b))
		if len(got) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	body := &closingBody{Reader: strings.NewReader("payload")}
	resp, err := fastClient(WithRetryNonIdempotent(true)).Post(srv.URL, "text/plain", body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []string{"payload", "payload"}, got, "the body is replayed on the retry")
	assert.Equal(t, 1, body.closed, "Post closes the body once, as http.Client.Post does")
}

func TestPostClosesTheBodyWhenTheRequestIsInvalid(t *testing.T) {
	body := &closingBody{Reader: strings.NewReader("payload")}
	_, err := New().Post("://bad", "text/plain", body)
	require.Error(t, err)
	assert.Equal(t, 1, body.closed)
}

func TestPostAcceptsANilBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, int64(0), r.ContentLength)
	}))
	defer srv.Close()

	resp, err := New().Post(srv.URL, "text/plain", nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

func TestDoTakesAnHTTPRequestAndRetriesIt(t *testing.T) {
	var (
		mu  sync.Mutex
		got []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()
		defer mu.Unlock()

		got = append(got, r.Method+" "+string(b))
		if len(got) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	ctx := context.WithValue(context.Background(), ctxKey{}, "v")

	var seen []any

	mw := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			seen = append(seen, r.Context().Value(ctxKey{}))
			return next.RoundTrip(r)
		})
	}
	body := &closingBody{Reader: strings.NewReader("payload")}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, srv.URL, body)
	require.NoError(t, err)

	var hc HTTPClient = fastClient(WithMiddleware(mw))

	resp, err := hc.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []string{"PUT payload", "PUT payload"}, got, "the body is replayed on the retry")
	assert.Equal(t, []any{"v", "v"}, seen, "both attempts carry the request's context")
	assert.Equal(t, 1, body.closed, "the body is closed, as http.Client.Do does")
}

func TestDoFollowsRedirectsLikeHTTPClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/old" {
			http.Redirect(w, r, "/new", http.StatusFound)
			return
		}

		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/old", nil)
	require.NoError(t, err)

	for name, hc := range map[string]HTTPClient{"standard": &http.Client{}, "retrying": New()} {
		resp, err := hc.Do(req)
		require.NoError(t, err, name)

		b, _ := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, "/new", string(b), name)
		assert.Equal(t, "/new", resp.Request.URL.Path, name)
	}
}

func TestDoClosesTheBodyOnACancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	body := &closingBody{Reader: strings.NewReader("payload")}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:1", body)
	require.NoError(t, err)
	_, err = New().Do(req)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, body.closed)
}

type closingBody struct {
	io.Reader
	closed int
}

func (c *closingBody) Close() error {
	c.closed++
	return nil
}
