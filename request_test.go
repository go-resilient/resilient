package resilient

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewRequestBodyTypes(t *testing.T) {
	const want = "hello body"

	testCases := []struct {
		name                  string
		body                  func() any
		expectedContentLength int64
	}{
		{name: "[]byte", body: func() any { return []byte(want) }, expectedContentLength: int64(len(want))},
		{name: "string", body: func() any { return want }, expectedContentLength: int64(len(want))},
		{
			name:                  "*bytes.Buffer",
			body:                  func() any { return bytes.NewBufferString(want) },
			expectedContentLength: int64(len(want)),
		},
		{
			name:                  "*bytes.Reader",
			body:                  func() any { return bytes.NewReader([]byte(want)) },
			expectedContentLength: int64(len(want)),
		},
		{
			name:                  "*strings.Reader",
			body:                  func() any { return strings.NewReader(want) },
			expectedContentLength: int64(len(want)),
		},
		{
			name:                  "io.ReadSeeker",
			body:                  func() any { return io.NewSectionReader(strings.NewReader(want), 0, int64(len(want))) },
			expectedContentLength: int64(len(want)),
		},
		{
			name:                  "io.Reader",
			body:                  func() any { return io.MultiReader(strings.NewReader(want)) },
			expectedContentLength: int64(len(want)),
		},
		{
			name:                  "func",
			body:                  func() any { return func() (io.Reader, error) { return strings.NewReader(want), nil } },
			expectedContentLength: 0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRequest(http.MethodPost, "http://example.com", tc.body())
			require.NoError(t, err, "NewRequest")

			for i := range 3 {
				require.Equal(t, want, readBody(t, req), "attempt %d body", i)
			}

			assert.Equal(t, tc.expectedContentLength, req.ContentLength, "ContentLength")
			require.NotNil(t, req.GetBody, "GetBody not set")
			rc, err := req.GetBody()
			require.NoError(t, err, "GetBody")

			b, _ := io.ReadAll(rc)
			assert.Equal(t, want, string(b), "GetBody body")
		})
	}
}

func TestNewRequestNoBody(t *testing.T) {
	testCases := []struct {
		name string
		body any
	}{
		{name: "nil", body: nil},
		{name: "empty string", body: ""},
		{name: "empty []byte", body: []byte{}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRequest(http.MethodGet, "http://example.com", tc.body)
			require.NoError(t, err, "NewRequest(%T)", tc.body)
			assert.Equal(t, nil, req.Body, "Body")
			assert.Zero(t, req.ContentLength, "ContentLength")
			assert.Nil(t, req.GetBody, "GetBody")
		})
	}
}

func TestNewRequestUnsupportedBody(t *testing.T) {
	_, err := NewRequest(http.MethodPost, "http://example.com", 42)
	require.Error(t, err, "expected error for int body")
}

func TestFromRequestWithGetBody(t *testing.T) {
	orig, _ := http.NewRequest(http.MethodPost, "http://example.com", strings.NewReader("abc"))
	req, err := FromRequest(orig)
	require.NoError(t, err, "FromRequest")
	require.NotSame(t, orig, req.Request, "FromRequest must clone, not reuse, the caller's request")

	for range 2 {
		require.Equal(t, "abc", readBody(t, req), "body")
	}

	assert.Equal(t, int64(3), req.ContentLength, "ContentLength")
}

func TestFromRequestWithoutGetBody(t *testing.T) {
	orig, _ := http.NewRequest(http.MethodPost, "http://example.com", io.MultiReader(strings.NewReader("xyz")))
	require.Nil(t, orig.GetBody, "test setup: expected no GetBody")
	req, err := FromRequest(orig)
	require.NoError(t, err, "FromRequest")

	for range 2 {
		require.Equal(t, "xyz", readBody(t, req), "body")
	}
}

func TestRequestWithContext(t *testing.T) {
	req, _ := NewRequest(http.MethodPost, "http://example.com", "abc")

	type key struct{}

	ctx := context.WithValue(context.Background(), key{}, "v")
	r2 := req.WithContext(ctx)
	assert.Equal(t, "v", r2.Context().Value(key{}), "context not applied")
	assert.Equal(t, "abc", readBody(t, r2), "body")
}

func TestBodyFuncCalledOncePerAttempt(t *testing.T) {
	var calls atomic.Int32

	body := func() (io.Reader, error) {
		calls.Add(1)
		return strings.NewReader("payload"), nil
	}

	var (
		got  []string
		mu   sync.Mutex
		hits atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()

		got = append(got, string(b))
		mu.Unlock()

		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	req, err := NewRequest(http.MethodPut, srv.URL, body)
	require.NoError(t, err)
	require.Equal(t, int32(0), calls.Load(), "NewRequest called the body func")

	resp, err := New(WithRetryWait(time.Millisecond, time.Millisecond)).DoRequest(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, int32(2), calls.Load(), "body func calls for 2 attempts")

	calls.Store(0)

	direct, _ := NewRequest(http.MethodPut, srv.URL, body)
	resp, err = http.DefaultClient.Do(direct.Request)
	require.NoError(t, err)
	resp.Body.Close()
	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, int32(1), calls.Load(), "direct send: body func calls")
	assert.Equal(t, []string{"payload", "payload", "payload"}, got, "direct send: server bodies")
}

func TestNewRequestBuffersUnseekableFile(t *testing.T) {
	pr, pw, err := os.Pipe()
	require.NoError(t, err)

	defer pr.Close()

	go func() {
		_, _ = io.WriteString(pw, "payload")
		pw.Close()
	}()

	var (
		mu   sync.Mutex
		got  []string
		hits atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()

		got = append(got, string(b))
		mu.Unlock()

		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	req, err := NewRequest(http.MethodPut, srv.URL, pr)
	require.NoError(t, err, "NewRequest(pipe)")
	assert.Equal(t, int64(len("payload")), req.ContentLength, "ContentLength")
	resp, err := New(WithRetryWait(time.Millisecond, time.Millisecond)).DoRequest(req)
	require.NoError(t, err)
	resp.Body.Close()
	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []string{"payload", "payload"}, got, "server bodies: want the piped body on both attempts")
}

func readBody(t *testing.T, r *Request) string {
	t.Helper()

	a, err := r.attempt()
	require.NoError(t, err, "attempt")

	if a.Body == nil {
		return ""
	}
	defer a.Body.Close()

	b, err := io.ReadAll(a.Body)
	require.NoError(t, err, "read body")

	return string(b)
}
