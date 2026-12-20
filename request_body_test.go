package resilient

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFuncBodyLength(t *testing.T) {
	sized := func() (io.Reader, error) { return strings.NewReader("abc"), nil }
	for name, tc := range map[string]struct {
		body any
		path string
		want string
	}{
		"has Len":            {sized, "/", "3 abc"},
		"has Len, redirect":  {sized, "/redirect", "3 abc"},
		"named func type":    {namedBodyFunc(sized), "/", "3 abc"},
		"empty":              {func() (io.Reader, error) { return strings.NewReader(""), nil }, "/", "0 "},
		"unknown length":     {func() (io.Reader, error) { return io.MultiReader(strings.NewReader("abc")), nil }, "/", "-1 abc"},
		"has Len and closes": {func() (io.Reader, error) { return &closableReader{Reader: strings.NewReader("abc")}, nil }, "/", "3 abc"},
	} {
		t.Run(name, func(t *testing.T) {
			url, send := bodyEchoServer(t, 1)
			req, err := NewRequest(http.MethodPut, url+tc.path, tc.body)
			require.NoError(t, err)
			assert.Equal(t, tc.want, send(req))
		})
	}
}

func TestFuncBodyKeepsCallersContentLength(t *testing.T) {
	url, send := bodyEchoServer(t, 0)
	req, err := NewRequest(http.MethodPut, url, func() (io.Reader, error) { return io.MultiReader(strings.NewReader("abc")), nil })
	require.NoError(t, err)

	req.ContentLength = 3
	assert.Equal(t, "3 abc", send(req))
}

func TestFuncBodyIsCalledOncePerSend(t *testing.T) {
	url, send := bodyEchoServer(t, 2)

	var opened, closed atomic.Int32

	req, err := NewRequest(http.MethodPut, url, func() (io.Reader, error) {
		opened.Add(1)
		return &closableReader{Reader: strings.NewReader("abc"), closed: &closed}, nil
	})
	require.NoError(t, err)
	assert.Zero(t, opened.Load(), "learning the length must not open the body early")
	send(req)
	assert.Equal(t, int32(3), opened.Load(), "opened")
	assert.Equal(t, int32(3), closed.Load(), "closed")
}

func TestRequestSetBody(t *testing.T) {
	url, send := bodyEchoServer(t, 1)
	req, err := NewRequest(http.MethodPut, url, "first")
	require.NoError(t, err)

	require.NoError(t, req.SetBody([]byte("second!")))
	assert.Equal(t, int64(7), req.ContentLength)
	assert.Equal(t, "7 second!", send(req))

	require.Error(t, req.SetBody(42))
	assert.Equal(t, "7 second!", send(req), "a failed SetBody changes nothing")

	require.NoError(t, req.SetBody(nil))
	assert.Nil(t, req.GetBody)
	assert.Equal(t, "0 ", send(req))
}

func TestRequestSetBodyLeavesCopiesAlone(t *testing.T) {
	url, send := bodyEchoServer(t, 0)
	req, err := NewRequest(http.MethodPut, url, "original")
	require.NoError(t, err)
	dup := req.WithContext(t.Context())
	require.NoError(t, dup.SetBody("changed"))
	assert.Equal(t, "8 original", send(req))
	assert.Equal(t, "7 changed", send(dup))
}

func TestRequestBodyBytesAndWriteTo(t *testing.T) {
	url, send := bodyEchoServer(t, 0)
	for name, body := range map[string]any{
		"bytes":  []byte("abc"),
		"reader": io.MultiReader(strings.NewReader("abc")),
		"func":   func() (io.Reader, error) { return strings.NewReader("abc"), nil },
	} {
		t.Run(name, func(t *testing.T) {
			req, err := NewRequest(http.MethodPut, url, body)
			require.NoError(t, err)
			b, err := req.BodyBytes()
			require.NoError(t, err)
			assert.Equal(t, "abc", string(b))
			b[0] = 'X'

			var buf bytes.Buffer

			n, err := req.WriteTo(&buf)
			require.NoError(t, err)
			assert.Equal(t, int64(3), n)
			assert.Equal(t, "abc", buf.String())
			assert.Contains(t, send(req), "abc", "reading the body must not consume it")
		})
	}
}

func TestRequestBodyBytesWithoutBody(t *testing.T) {
	req := newReq(t, "http://x.test")
	b, err := req.BodyBytes()
	require.NoError(t, err)
	assert.Nil(t, b)

	n, err := req.WriteTo(io.Discard)
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestRequestBodyBytesErrors(t *testing.T) {
	boom := errors.New("boom")
	req, err := NewRequest(http.MethodPut, "http://x.test", func() (io.Reader, error) { return nil, boom })
	require.NoError(t, err)
	_, err = req.BodyBytes()
	require.ErrorIs(t, err, boom)
	_, err = req.WriteTo(io.Discard)
	require.ErrorIs(t, err, boom)
}

type namedBodyFunc func() (io.Reader, error)

func bodyEchoServer(t *testing.T, n int32) (string, func(*Request) string) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		if hits.Add(1) <= n {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/", http.StatusTemporaryRedirect)
			return
		}

		_, _ = io.WriteString(w, fmt.Sprintf("%d %s", r.ContentLength, b))
	}))
	t.Cleanup(srv.Close)

	return srv.URL, func(req *Request) string {
		resp, err := fastClient().DoRequest(req)
		require.NoError(t, err)

		defer resp.Body.Close()

		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return string(b)
	}
}

type closableReader struct {
	*strings.Reader
	closed *atomic.Int32
}

func (r *closableReader) Close() error {
	if r.closed != nil {
		r.closed.Add(1)
	}

	return nil
}
