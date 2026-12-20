package resilient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBearerAuthResendsBigSeekableBody(t *testing.T) {
	payload := bigPayload()
	srv, good := earlyServer(t, payload, func(r *http.Request) (int, bool) {
		return http.StatusUnauthorized, r.Header.Get("Authorization") != "Bearer t2"
	})

	for i := range 5 {
		c := New(WithMiddleware(BearerAuth(&rotatingTokens{})), WithRetryMax(0))
		resp, err := c.Put(srv.URL, "application/octet-stream", bytes.NewReader(payload))
		require.NoError(t, err, "run %d", i)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode, "run %d", i)
	}

	assert.Equal(t, int32(5), good.Load(), "server verified full bodies")
}

func TestDoRetriesBigSeekableBodyAfterEarlyResponse(t *testing.T) {
	payload := bigPayload()
	path := filepath.Join(t.TempDir(), "payload")
	require.NoError(t, os.WriteFile(path, payload, 0o600))

	testCases := []struct {
		name    string
		newBody func(t *testing.T) io.Reader
	}{
		{name: "*bytes.Reader", newBody: func(*testing.T) io.Reader { return bytes.NewReader(payload) }},
		{name: "*strings.Reader", newBody: func(*testing.T) io.Reader { return strings.NewReader(string(payload)) }},
		{
			name: "*os.File",
			newBody: func(t *testing.T) io.Reader {
				f, err := os.Open(path)
				require.NoError(t, err)
				t.Cleanup(func() { f.Close() })

				return f
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32

			srv, good := earlyServer(t, payload, func(*http.Request) (int, bool) {
				return http.StatusServiceUnavailable, hits.Add(1)%3 != 0
			})

			for i := range 10 {
				hits.Store(0)

				resp, err := New(WithRetryWait(0, 0), WithRetryMax(2)).Put(srv.URL, "", tc.newBody(t))
				require.NoError(t, err, "run %d", i)
				resp.Body.Close()
				require.Equal(t, http.StatusOK, resp.StatusCode, "run %d", i)
			}

			assert.Equal(t, int32(10), good.Load(), "server verified full bodies")
		})
	}
}

func TestDoFollows307WithBigSeekableBody(t *testing.T) {
	payload := bigPayload()
	srv, good := earlyServer(t, payload, func(r *http.Request) (int, bool) { return 0, false })
	mux := http.NewServeMux()
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		http.Redirect(w, r, srv.URL+"/b", http.StatusTemporaryRedirect)
	})
	front := httptest.NewServer(mux)
	t.Cleanup(front.Close)

	for i := range 5 {
		resp, err := New(WithRetryMax(0)).Put(front.URL+"/a", "", bytes.NewReader(payload))
		require.NoError(t, err, "run %d", i)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode, "run %d", i)
	}

	assert.Equal(t, int32(5), good.Load(), "second hop verified full bodies")
}

func TestStandardClientClosesGetBodyReaders(t *testing.T) {
	srv, hits := failThenOK(t, 2, http.StatusServiceUnavailable)
	bodies := &countedBodies{data: "payload"}
	hreq, err := http.NewRequest(http.MethodPost, srv.URL, nil)
	require.NoError(t, err)

	hreq.Body = bodies.open()
	hreq.ContentLength = int64(len(bodies.data))
	hreq.GetBody = func() (io.ReadCloser, error) { return bodies.open(), nil }

	resp, err := fastClient(WithRetryNonIdempotent(true)).StandardClient().Do(hreq)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, int32(3), hits.Load(), "server requests")

	opened, closed := bodies.waitClosed()
	assert.Equal(t, int32(4), opened, "readers opened (Body plus 3 GetBody)")
	assert.Equal(t, int32(4), closed, "readers closed")
}

func TestDoClosesFuncBodyReaders(t *testing.T) {
	srv, _ := failThenOK(t, 2, http.StatusServiceUnavailable)
	bodies := &countedBodies{data: "payload"}
	req, err := NewRequest(http.MethodPost, srv.URL, func() (io.Reader, error) { return bodies.open(), nil })
	require.NoError(t, err)
	resp, err := fastClient(WithRetryNonIdempotent(true)).DoRequest(req)
	require.NoError(t, err)
	resp.Body.Close()

	opened, closed := bodies.waitClosed()
	assert.Equal(t, int32(3), opened, "readers opened for 3 attempts")
	assert.Equal(t, int32(3), closed, "readers closed")
}

func TestBearerAuthTokenErrorClosesFuncBodyReader(t *testing.T) {
	srv, hits := failThenOK(t, 0, 0)
	bodies := &countedBodies{data: "payload"}
	req, err := NewRequest(http.MethodPost, srv.URL, func() (io.Reader, error) { return bodies.open(), nil })
	require.NoError(t, err)
	resp, err := fastClient(WithMiddleware(BearerAuth(&failingTokens{}))).DoRequest(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, int32(1), hits.Load(), "server requests")

	opened, closed := bodies.waitClosed()
	assert.Equal(t, int32(2), opened, "readers opened for 2 attempts")
	assert.Equal(t, int32(2), closed, "readers closed")
}

func TestReaderAtBodyIsNeverMovedAfterNewRequest(t *testing.T) {
	spy := &spyReaderAt{Reader: strings.NewReader("payload")}
	req, err := NewRequest(http.MethodPut, "http://example.com", spy)
	require.NoError(t, err)

	for i := range 3 {
		require.Equal(t, "payload", readBody(t, req), "attempt %d", i)
	}

	assert.Equal(t, int32(0), spy.reads.Load(), "Read calls on the caller's reader")
	assert.Equal(t, int32(3), spy.seeks.Load(), "Seek calls on the caller's reader (NewRequest's size probe: offset, end, back)")
}

func TestReadSeekerWithoutReaderAtIsBufferedOnce(t *testing.T) {
	src := strings.NewReader("payload")
	_, _ = io.CopyN(io.Discard, src, 3)
	body := &seekOnly{rs: src}
	req, err := NewRequest(http.MethodPut, "http://example.com", body)
	require.NoError(t, err)
	assert.Equal(t, int64(4), req.ContentLength, "what is left from the offset")

	for i := range 3 {
		require.Equal(t, "load", readBody(t, req), "attempt %d", i)
	}

	assert.Equal(t, int32(3), body.seeks.Load(), "Seek calls: offset, end and back, all in NewRequest")
}

func TestReaderAtBodyIsSentFromCurrentOffset(t *testing.T) {
	var (
		mu  sync.Mutex
		got []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()

		got = append(got, string(b))
		n := len(got)
		mu.Unlock()

		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)

	body := strings.NewReader("payload")
	_, _ = io.CopyN(io.Discard, body, 3)
	resp, err := fastClient().Put(srv.URL, "", body)
	require.NoError(t, err)
	resp.Body.Close()
	mu.Lock()
	defer mu.Unlock()

	assert.Equal(t, []string{"load", "load"}, got, "want the body from the reader's offset on both attempts")
}

func TestRequestsSharingOneReaderAtSendConcurrently(t *testing.T) {
	payload := []byte(strings.Repeat("0123456789", 100_000))
	srv, good := earlyServer(t, payload, func(*http.Request) (int, bool) { return 0, false })
	shared := bytes.NewReader(payload)

	reqs := make([]*Request, 0, 4)

	for range 4 {
		req, err := NewRequest(http.MethodPut, srv.URL, shared)
		require.NoError(t, err)

		reqs = append(reqs, req)
	}

	c := fastClient()

	var wg sync.WaitGroup
	for _, req := range reqs {
		wg.Go(func() {
			resp, err := c.DoRequest(req)
			if !assert.NoError(t, err) {
				return
			}

			resp.Body.Close()
		})
	}

	wg.Wait()
	assert.Equal(t, int32(4), good.Load(), "server verified full bodies")
}

func TestDoLeavesCallerFileOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payload")
	require.NoError(t, os.WriteFile(path, []byte("payload"), 0o600))
	f, err := os.Open(path)
	require.NoError(t, err)

	defer f.Close()

	srv, _ := failThenOK(t, 1, http.StatusServiceUnavailable)
	for i := range 2 {
		req, err := NewRequest(http.MethodPut, srv.URL, f)
		require.NoError(t, err)
		resp, err := fastClient().DoRequest(req)
		require.NoError(t, err, "DoRequest %d", i)
		resp.Body.Close()
	}

	_, err = f.Stat()
	assert.NoError(t, err, "caller's file after Do, want it still open")
}

func TestBearerAuthClosesUnsentRetryBodyWhenNoFreshToken(t *testing.T) {
	testCases := []struct {
		name    string
		refresh func() (string, error)
	}{
		{name: "same token", refresh: func() (string, error) { return "tok", nil }},
		{name: "empty token", refresh: func() (string, error) { return "", nil }},
		{name: "refresh error", refresh: func() (string, error) { return "", errors.New("idp down") }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, seen := authServer(t, "never")
			bodies := &countedBodies{data: "payload"}
			req, err := NewRequest(http.MethodPost, srv.URL, func() (io.Reader, error) { return bodies.open(), nil })
			require.NoError(t, err)
			resp, err := fastClient(WithMiddleware(BearerAuth(refreshTokens{tc.refresh}))).DoRequest(req)
			require.NoError(t, err)
			resp.Body.Close()

			auths, _ := seen()

			require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "want the 401 without re-sending")
			require.Len(t, auths, 1, "want the 401 without re-sending")

			opened, closed := bodies.waitClosed()
			assert.Equal(t, opened, closed, "every reader must be closed")
		})
	}
}

type countedBodies struct {
	data           string
	opened, closed atomic.Int32
}

func (c *countedBodies) open() io.ReadCloser {
	c.opened.Add(1)
	return &countedBody{r: strings.NewReader(c.data), closed: &c.closed}
}

func (c *countedBodies) waitClosed() (opened, closed int32) {
	deadline := time.Now().Add(2 * time.Second)
	for c.closed.Load() < c.opened.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	return c.opened.Load(), c.closed.Load()
}

type countedBody struct {
	r      *strings.Reader
	closed *atomic.Int32
	once   sync.Once
}

func (b *countedBody) Close() error {
	b.once.Do(func() { b.closed.Add(1) })
	return nil
}

func (b *countedBody) Read(p []byte) (int, error) { return b.r.Read(p) }

type failingTokens struct{ calls atomic.Int32 }

func (s *failingTokens) Token(context.Context, string) (string, error) {
	if s.calls.Add(1) == 1 {
		return "", errors.New("token service down")
	}

	return "tok", nil
}

type refreshTokens struct {
	refresh func() (string, error)
}

func (s refreshTokens) Token(_ context.Context, rejected string) (string, error) {
	if rejected == "" {
		return "tok", nil
	}

	return s.refresh()
}

type rotatingTokens struct {
	mu  sync.Mutex
	cur string
}

func (s *rotatingTokens) Token(_ context.Context, rejected string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case s.cur == "":
		s.cur = "t1"
	case rejected == s.cur:
		s.cur = "t2"
	}

	return s.cur, nil
}

type seekOnly struct {
	rs    io.ReadSeeker
	seeks atomic.Int32
}

func (s *seekOnly) Read(p []byte) (int, error) { return s.rs.Read(p) }

func (s *seekOnly) Seek(off int64, whence int) (int64, error) {
	s.seeks.Add(1)
	return s.rs.Seek(off, whence)
}

type spyReaderAt struct {
	*strings.Reader
	reads, seeks atomic.Int32
}

func (s *spyReaderAt) Read(p []byte) (int, error) {
	s.reads.Add(1)
	return s.Reader.Read(p)
}

func (s *spyReaderAt) Seek(off int64, whence int) (int64, error) {
	s.seeks.Add(1)
	return s.Reader.Seek(off, whence)
}

func bigPayload() []byte {
	p := make([]byte, 8<<20)
	for i := range p {
		p[i] = byte(i*7 + i/251)
	}

	return p
}

func earlyServer(t *testing.T, want []byte, early func(r *http.Request) (status int, ok bool)) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var good atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status, ok := early(r); ok {
			w.Header().Set("Connection", "close")
			w.WriteHeader(status)

			return
		}

		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, want) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		good.Add(1)
	}))
	t.Cleanup(srv.Close)

	return srv, &good
}
