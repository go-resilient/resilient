package resilient

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJSONRoundTrip(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "application/json" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		var in user

		_ = json.NewDecoder(r.Body).Decode(&in)
		in.ID = 7
		_ = json.NewEncoder(w).Encode(in)
	})

	var out user

	resp, err := fastClient(WithBaseURL(srv.URL)).JSON(context.Background(), http.MethodPost, "users", user{Name: "ada"}, &out)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, user{ID: 7, Name: "ada"}, out)

	_, rerr := resp.Body.Read(make([]byte, 1))
	assert.Error(t, rerr, "DoJSON left the body open")
}

func TestJSONNoContentAndEmptyBody(t *testing.T) {
	testCases := []struct {
		name   string
		status int
	}{
		{name: "204 No Content", status: http.StatusNoContent},
		{name: "200 with empty body", status: http.StatusOK},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status) })
			out := user{ID: 1}
			_, err := fastClient().JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
			assert.NoError(t, err)
			assert.Equal(t, 1, out.ID, "want no decode")
		})
	}
}

func TestJSONDecodeError(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "not json") })

	var out user

	resp, err := fastClient().JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
	require.ErrorContains(t, err, "decoding response")
	require.NotNil(t, resp)
}

func TestJSONHTTPError(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code":"missing","message":"no such user"}`)
	})

	var out user

	resp, err := fastClient().JSON(context.Background(), http.MethodGet, srv.URL+"/users/9", nil, &out)

	var herr *HTTPError
	require.ErrorAs(t, err, &herr)
	require.NotNil(t, resp)
	require.Equal(t, 404, herr.StatusCode)
	require.Equal(t, "404 Not Found", herr.Status)
	require.Equal(t, "GET", herr.Method)
	require.Equal(t, srv.URL+"/users/9", herr.URL)
	require.Equal(t, "application/json", herr.Header.Get("Content-Type"))
	assert.Contains(t, herr.Error(), "404 Not Found")
	assert.Contains(t, herr.Error(), "/users/9")

	var apiErr struct{ Code, Message string }
	require.NoError(t, herr.JSON(&apiErr))
	require.Equal(t, "missing", apiErr.Code)
}

func TestHTTPErrorBodyCapped(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, strings.Repeat("x", 100<<10))
	})
	_, err := fastClient().JSON(context.Background(), http.MethodGet, srv.URL, nil, nil)

	var herr *HTTPError
	require.ErrorAs(t, err, &herr)
	require.Len(t, herr.Body, 64<<10)
}

func TestDoJSONWithPassthrough(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"retry":true}`)
	})
	c := fastClient(WithRetryMax(1), WithErrorHandler(PassthroughErrorHandler))

	var out user

	_, err := c.JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)

	var herr *HTTPError
	require.ErrorAs(t, err, &herr)
	require.Equal(t, 503, herr.StatusCode)
	require.Equal(t, `{"retry":true}`, string(herr.Body))
}

func TestDoJSONRespectsBodyLimit(t *testing.T) {
	srv := jsonServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		_, _ = io.WriteString(w, `{"name":"`+strings.Repeat("x", 100)+`"}`)
	})

	var out user

	_, err := fastClient(WithMaxResponseBodySize(20)).JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
	require.ErrorIs(t, err, ErrBodyTooLarge)
}

func TestNewJSONRequest(t *testing.T) {
	req, err := NewJSONRequest(context.Background(), http.MethodGet, "http://x", nil)
	require.NoError(t, err)
	require.Equal(t, nil, req.Body)
	require.Empty(t, req.Header.Get("Content-Type"))
	require.Equal(t, "application/json", req.Header.Get("Accept"))

	req, err = NewJSONRequest(context.Background(), http.MethodPost, "http://x", map[string]int{"a": 1})
	require.NoError(t, err)
	require.Equal(t, int64(len(`{"a":1}`)), req.ContentLength)
	require.Equal(t, "application/json", req.Header.Get("Content-Type"))
	require.NotNil(t, req.GetBody)

	_, err = NewJSONRequest(context.Background(), http.MethodPost, "http://x", make(chan int))
	require.Error(t, err, "want a marshal error")
}

type user struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

func jsonServer(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	return srv
}
