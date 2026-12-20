package resilient

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBodyMethodsCloseBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	type call func(c *Client, ctx context.Context, url string, body io.Reader) (*http.Response, error)

	methods := map[string]call{
		"Post": func(c *Client, _ context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.Post(u, testContentType, b)
		},
		"PostWithContext": func(c *Client, ctx context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.PostWithContext(ctx, u, testContentType, b)
		},
		"Put": func(c *Client, _ context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.Put(u, testContentType, b)
		},
		"PutWithContext": func(c *Client, ctx context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.PutWithContext(ctx, u, testContentType, b)
		},
		"Patch": func(c *Client, _ context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.Patch(u, testContentType, b)
		},
		"PatchWithContext": func(c *Client, ctx context.Context, u string, b io.Reader) (*http.Response, error) {
			return c.PatchWithContext(ctx, u, testContentType, b)
		},
	}

	cases := []struct {
		name    string
		url     string
		ctx     context.Context
		wantErr bool
	}{
		{name: "success", url: srv.URL, ctx: context.Background()},
		{name: "invalid URL", url: "://bad", ctx: context.Background(), wantErr: true},
		{name: "cancelled context", url: srv.URL, ctx: cancelled, wantErr: true},
	}
	for name, m := range methods {
		for _, tc := range cases {
			if !strings.HasSuffix(name, "WithContext") && tc.ctx != context.Background() {
				continue
			}

			t.Run(name+"/"+tc.name, func(t *testing.T) {
				body := &closeTrackingBody{Reader: strings.NewReader("payload")}

				resp, err := m(fastClient(WithRetryMax(0)), tc.ctx, tc.url, body)
				if tc.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					resp.Body.Close()
				}

				assert.True(t, body.closed.Load(), "body closed")
			})
		}
	}
}

func TestRetryErrorCarriesLastResponse(t *testing.T) {
	big := strings.Repeat("x", maxErrorBody+100)

	cases := []struct {
		name     string
		body     string
		maxBody  int64
		wantBody string
	}{
		{name: "JSON body", body: `{"error":"overloaded"}`, wantBody: `{"error":"overloaded"}`},
		{name: "body over the limit", body: big, wantBody: big[:maxErrorBody]},
		{name: "MaxResponseBodySize smaller", body: big, maxBody: 10, wantBody: big[:10]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := hits.Add(1)

				w.Header().Set(HeaderContentType, "application/json")
				w.Header().Set(testHeader, strconv.Itoa(int(n)))
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(srv.Close)

			opts := []Option{WithRetryMax(2)}
			if tc.maxBody > 0 {
				opts = append(opts, WithMaxResponseBodySize(tc.maxBody))
			}

			_, err := fastClient(opts...).Get(srv.URL)

			var rerr *RetryError
			require.ErrorAs(t, err, &rerr)
			assert.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode)
			assert.Equal(t, 3, rerr.Attempts)
			assert.Equal(t, "3", rerr.Header.Get(testHeader), "header of the last response")
			assert.Equal(t, "application/json", rerr.Header.Get(HeaderContentType))
			assert.Equal(t, tc.wantBody, string(rerr.Body))
		})
	}
}

func TestRetryErrorWithoutResponseHasNoBody(t *testing.T) {
	url, _ := connServer(t)
	_, err := fastClient(WithRetryMax(1)).Get(url + "/drop")

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	assert.Zero(t, rerr.StatusCode)
	assert.Nil(t, rerr.Header)
	assert.Nil(t, rerr.Body)
}

func TestRetryErrorBodyThroughStandardClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(testHeader, "why")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream down")
	}))
	t.Cleanup(srv.Close)
	_, err := fastClient(WithRetryMax(1)).StandardClient().Get(srv.URL)

	var uerr *url.Error
	require.ErrorAs(t, err, &uerr)

	var rerr *RetryError
	require.ErrorAs(t, err, &rerr)
	assert.Equal(t, "why", rerr.Header.Get(testHeader))
	assert.Equal(t, "upstream down", string(rerr.Body))
}

func TestRetryErrorBodyKeepsConnectionRetired(t *testing.T) {
	big := strings.Repeat("x", maxErrorBody+1)

	for name, opts := range map[string][]Option{
		"plain":      nil,
		"ETag cache": {WithETagCache(NewMemoryCache(4))},
	} {
		t.Run("final body over the limit/"+name, func(t *testing.T) {
			url, conns := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/503" {
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = io.WriteString(w, big)

					return
				}

				_, _ = io.WriteString(w, "ok")
			})

			c := fastClient(append([]Option{WithRetryMax(0)}, opts...)...)
			for range 3 {
				_, err := c.Get(url + "/503")

				var rerr *RetryError
				require.ErrorAs(t, err, &rerr)
				assert.Equal(t, big[:maxErrorBody], string(rerr.Body))
			}

			getOK(t, c.Get, url)
			atLeastNewConns(t, 4, conns, "connections: no call's last 503 is reused")
		})
	}

	t.Run("retried 5xx", func(t *testing.T) {
		url, conns := statusSeqServer(t, 503, 503, 503)
		_, err := fastClient(WithRetryMax(2)).Get(url)

		var rerr *RetryError
		require.ErrorAs(t, err, &rerr)
		assert.Equal(t, "ok", string(rerr.Body))
		atLeastNewConns(t, 3, conns, "connections: the 503s that were retried aren't reused")
	})
}

func TestRetryErrorBodyComplete(t *testing.T) {
	const body = `{"err":"x"}`

	for _, delay := range []time.Duration{0, time.Millisecond, 20 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			url, _ := countingServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(HeaderContentLength, strconv.Itoa(len(body)))
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, body[:len(body)-1])
				w.(http.Flusher).Flush()
				time.Sleep(delay)

				_, _ = io.WriteString(w, body[len(body)-1:])
			})

			c := fastClient(WithRetryMax(0))
			for range 10 {
				_, err := c.Get(url)

				var rerr *RetryError
				require.ErrorAs(t, err, &rerr)
				require.Equal(t, body, string(rerr.Body))
			}
		})
	}
}

func TestRetryErrorBodyReadBounded(t *testing.T) {
	cases := []struct {
		name     string
		delay    time.Duration
		opts     []Option
		ctxLimit time.Duration
		want     time.Duration
	}{
		{name: "AttemptTimeout", opts: []Option{WithAttemptTimeout(100 * time.Millisecond)}, want: 100 * time.Millisecond},
		{
			name: "what is left of AttemptTimeout", delay: 250 * time.Millisecond,
			opts: []Option{WithAttemptTimeout(400 * time.Millisecond)}, want: 400 * time.Millisecond,
		},
		{name: "context", ctxLimit: 200 * time.Millisecond, want: 200 * time.Millisecond},
		{name: "no deadline", opts: []Option{WithTimeout(0), WithAttemptTimeout(0)}, want: errorBodyReadTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url := stalled5xxServer(t, tc.delay)
			ctx := context.Background()

			if tc.ctxLimit > 0 {
				var cancel context.CancelFunc

				ctx, cancel = context.WithTimeout(ctx, tc.ctxLimit)
				defer cancel()
			}

			c := fastClient(append([]Option{WithRetryMax(0)}, tc.opts...)...)
			start := time.Now()
			done := make(chan error, 1)

			go func() {
				_, err := c.GetWithContext(ctx, url)
				done <- err
			}()

			var err error
			select {
			case err = <-done:
			case <-time.After(tc.want + 2*time.Second):
				require.FailNow(t, "the call is still reading the stalled body")
			}

			elapsed := time.Since(start)
			assert.GreaterOrEqual(t, elapsed, tc.want-10*time.Millisecond)
			assert.Less(t, elapsed, tc.want+timingSlack)

			var rerr *RetryError
			require.ErrorAs(t, err, &rerr)
			assert.Equal(t, http.StatusServiceUnavailable, rerr.StatusCode)
			assert.Equal(t, "partial", string(rerr.Body))
		})
	}
}

func TestDiscardedBodyDrainBounded(t *testing.T) {
	const attemptTimeout = 300 * time.Millisecond

	cases := []struct {
		name   string
		prefix string
		opts   []Option
		want   time.Duration
	}{
		{name: "retried", prefix: "partial", opts: []Option{WithRetryMax(1)}, want: 2 * attemptTimeout},
		{
			name: "last, stalled after what RetryError.Body keeps", prefix: "0123456789",
			opts: []Option{WithRetryMax(0), WithMaxResponseBodySize(10)}, want: attemptTimeout,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url := stalledBodyServer(t, http.StatusTooManyRequests, tc.prefix)
			c := fastClient(append([]Option{WithTimeout(0), WithAttemptTimeout(attemptTimeout)}, tc.opts...)...)
			start := time.Now()
			done := make(chan error, 1)

			go func() {
				_, err := c.Get(url)
				done <- err
			}()

			var err error
			select {
			case err = <-done:
			case <-time.After(tc.want + 2*time.Second):
				require.FailNow(t, "the call is still draining the stalled body")
			}

			assert.Less(t, time.Since(start), tc.want+timingSlack)

			var rerr *RetryError
			require.ErrorAs(t, err, &rerr)
			assert.Equal(t, http.StatusTooManyRequests, rerr.StatusCode)
		})
	}
}

func TestAttemptHook(t *testing.T) {
	cases := []struct {
		name    string
		seq     []int
		retries int
		want    []attemptSummary
	}{
		{
			name: "succeeds first time", retries: 2,
			want: []attemptSummary{{Attempt: 0, StatusCode: 200, Sent: true}},
		},
		{
			name: "retried", seq: []int{503, 500}, retries: 2,
			want: []attemptSummary{
				{Attempt: 0, StatusCode: 503, Retrying: true, Wait: true, Sent: true},
				{Attempt: 1, StatusCode: 500, Retrying: true, Wait: true, Sent: true},
				{Attempt: 2, StatusCode: 200, Sent: true},
			},
		},
		{
			name: "exhausted", seq: []int{503, 503, 503}, retries: 1,
			want: []attemptSummary{
				{Attempt: 0, StatusCode: 503, Retrying: true, Wait: true, Sent: true},
				{Attempt: 1, StatusCode: 503, Sent: true},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url, _ := statusSeqServer(t, tc.seq...)

			var rec hookRecorder

			resp, err := fastClient(WithRetryMax(tc.retries), WithAttemptHook(rec.hook)).Get(url)
			if err == nil {
				resp.Body.Close()
			}

			infos := rec.all()
			assert.Equal(t, tc.want, summarize(infos))

			for _, in := range infos {
				require.NotNil(t, in.Request)
				assert.Equal(t, url, in.Request.URL.String())
				assert.Positive(t, in.Duration)
			}
		})
	}
}

func TestAttemptHookTransportErrors(t *testing.T) {
	url, _ := connServer(t)

	var rec hookRecorder

	_, err := fastClient(WithRetryMax(1), WithAttemptHook(rec.hook)).Get(url + "/drop")
	require.Error(t, err)
	assert.Equal(t, []attemptSummary{
		{Attempt: 0, Err: true, Retrying: true, Wait: true, Sent: true},
		{Attempt: 1, Err: true, Sent: true},
	}, summarize(rec.all()))
}

func TestAttemptHookRefusedByBreaker(t *testing.T) {
	url, _ := statusSeqServer(t, 503, 503, 503)

	var rec hookRecorder

	cb := NewCircuitBreaker(WithFailureThreshold(1))
	_, err := fastClient(WithRetryMax(2), WithCircuitBreaker(cb), WithAttemptHook(rec.hook)).Get(url)
	require.ErrorIs(t, err, ErrCircuitOpen)

	infos := rec.all()
	assert.Equal(t, []attemptSummary{
		{Attempt: 0, StatusCode: 503, Retrying: true, Wait: true, Sent: true},
		{Attempt: 1, Err: true},
	}, summarize(infos))
	assert.ErrorIs(t, infos[1].Err, ErrCircuitOpen)
	assert.Zero(t, infos[1].Duration)
}

func TestAttemptHookContextCancelled(t *testing.T) {
	srv, _ := hangingServer(t)

	var rec hookRecorder

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := fastClient(WithRetryMax(2), WithAttemptHook(rec.hook)).GetWithContext(ctx, srv.URL)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	infos := rec.all()
	require.Len(t, infos, 1)
	assert.Equal(t, attemptSummary{Attempt: 0, Err: true, Sent: true}, summarize(infos)[0])
	assert.ErrorIs(t, infos[0].Err, context.DeadlineExceeded)
}

func TestAttemptHookFromCache(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderETag, `"v1"`)

		if r.Header.Get(HeaderIfNoneMatch) == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	var rec hookRecorder

	c := fastClient(WithETagCache(NewMemoryCache(4)), WithAttemptHook(rec.hook))
	for range 2 {
		resp, err := c.Get(srv.URL)
		require.NoError(t, err)

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	assert.Equal(t, []attemptSummary{
		{Attempt: 0, StatusCode: 200, Sent: true},
		{Attempt: 0, StatusCode: 200, FromCache: true, Sent: true},
	}, summarize(rec.all()))
}

func TestAttemptHookPrepareRetryError(t *testing.T) {
	url, _ := statusSeqServer(t, 503)

	var rec hookRecorder

	perr := errors.New("prepare failed")
	_, err := fastClient(WithRetryMax(2), WithAttemptHook(rec.hook),
		WithPrepareRetry(func(*http.Request) error { return perr })).Get(url)
	require.ErrorIs(t, err, perr)
	assert.Equal(t, []attemptSummary{
		{Attempt: 0, StatusCode: 503, Retrying: true, Wait: true, Sent: true},
		{Attempt: 1, Err: true},
	}, summarize(rec.all()))
}

func TestAttemptHookNotSent(t *testing.T) {
	fresh := func(t *testing.T) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/fail" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			w.Header().Set(HeaderCacheControl, "max-age=60")
			w.Header().Set(HeaderETag, `"v1"`)
			_, _ = io.WriteString(w, "ok")
		}))
		t.Cleanup(srv.Close)

		return srv.URL
	}
	get := func(_ *testing.T, c *Client, ctx context.Context, url string) {
		resp, err := c.GetWithContext(ctx, url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	t.Run("context ended before the call", func(t *testing.T) {
		url, _ := statusSeqServer(t)

		var rec hookRecorder

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		get(t, fastClient(WithAttemptHook(rec.hook)), ctx, url)
		infos := rec.all()
		assert.Equal(t, []attemptSummary{{Attempt: 0, Err: true}}, summarize(infos))
		assert.ErrorIs(t, infos[0].Err, context.Canceled)
	})
	t.Run("fresh cache entry", func(t *testing.T) {
		url := fresh(t)

		var rec hookRecorder

		c := fastClient(WithETagCache(NewMemoryCache(4), WithFreshness()), WithAttemptHook(rec.hook))
		get(t, c, context.Background(), url)
		get(t, c, context.Background(), url)
		assert.Equal(t, []attemptSummary{
			{Attempt: 0, StatusCode: 200, Sent: true},
			{Attempt: 0, StatusCode: 200, FromCache: true},
		}, summarize(rec.all()))
	})
	t.Run("refused by the breaker, answered by the cache", func(t *testing.T) {
		url := fresh(t)

		var rec hookRecorder

		cb := NewCircuitBreaker(WithFailureThreshold(1))

		c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb),
			WithETagCache(NewMemoryCache(4), WithFreshness()), WithAttemptHook(rec.hook))
		for _, p := range []string{"/x", "/fail", "/x"} {
			get(t, c, context.Background(), url+p)
		}

		infos := rec.all()
		assert.Equal(t, []attemptSummary{
			{Attempt: 0, StatusCode: 200, Sent: true},
			{Attempt: 0, StatusCode: 500, Sent: true},
			{Attempt: 0, StatusCode: 200, FromCache: true},
		}, summarize(infos))
		assert.Zero(t, infos[2].Duration)
	})
	t.Run("stale-while-revalidate", func(t *testing.T) {
		refresh := make(chan struct{})

		var hits atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) > 1 {
				<-refresh
			}

			w.Header().Set(HeaderCacheControl, "max-age=0, stale-while-revalidate=60")
			w.Header().Set(HeaderETag, `"v1"`)
			_, _ = io.WriteString(w, "ok")
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(func() { close(refresh) })

		var rec hookRecorder

		c := fastClient(WithETagCache(NewMemoryCache(4), WithFreshness(), WithStaleWhileRevalidate(time.Minute)),
			WithAttemptHook(rec.hook))
		get(t, c, context.Background(), srv.URL)
		get(t, c, context.Background(), srv.URL)
		require.Eventually(t, func() bool { return hits.Load() == 2 }, time.Second, time.Millisecond)
		get(t, c, context.Background(), srv.URL)
		assert.Equal(t, []attemptSummary{
			{Attempt: 0, StatusCode: 200, Sent: true},
			{Attempt: 0, StatusCode: 200, FromCache: true},
			{Attempt: 0, StatusCode: 200, FromCache: true},
		}, summarize(rec.all()))
	})
}

func TestAttemptFromContext(t *testing.T) {
	url, _ := statusSeqServer(t, 503, 503)

	var (
		mu  sync.Mutex
		got []int
	)

	mw := func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			n, ok := AttemptFromContext(r.Context())
			assert.True(t, ok)
			mu.Lock()

			got = append(got, n)
			mu.Unlock()

			return next.RoundTrip(r)
		})
	}
	getOK(t, fastClient(WithRetryMax(2), WithMiddleware(mw)).Get, url)
	assert.Equal(t, []int{0, 1, 2}, got)

	_, ok := AttemptFromContext(context.Background())
	assert.False(t, ok)
}

type closeTrackingBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *closeTrackingBody) Close() error {
	b.closed.Store(true)
	return nil
}

func countingServer(t *testing.T, h http.HandlerFunc) (string, *atomic.Int32) {
	t.Helper()

	var conns atomic.Int32

	srv := httptest.NewUnstartedServer(h)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv.URL, &conns
}

func stalled5xxServer(t *testing.T, delay time.Duration) string {
	t.Helper()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.Header().Set(HeaderContentLength, "100")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))

	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	return srv.URL
}

func stalledBodyServer(t *testing.T, status int, prefix string) string {
	t.Helper()

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderContentLength, strconv.Itoa(len(prefix)+100))
		w.WriteHeader(status)
		_, _ = io.WriteString(w, prefix)
		w.(http.Flusher).Flush()

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))

	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	return srv.URL
}

type hookRecorder struct {
	mu    sync.Mutex
	infos []AttemptInfo
}

func (h *hookRecorder) hook(_ context.Context, info AttemptInfo) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.infos = append(h.infos, info)
}

func (h *hookRecorder) all() []AttemptInfo {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]AttemptInfo(nil), h.infos...)
}

type attemptSummary struct {
	Attempt    int
	StatusCode int
	Err        bool
	Retrying   bool
	Wait       bool
	FromCache  bool
	Sent       bool
}

func summarize(infos []AttemptInfo) []attemptSummary {
	out := make([]attemptSummary, len(infos))
	for i, in := range infos {
		out[i] = attemptSummary{
			Attempt: in.Attempt, StatusCode: in.StatusCode, Err: in.Err != nil, Retrying: in.Retrying,
			Wait: in.Wait > 0, FromCache: in.FromCache, Sent: in.Sent,
		}
	}

	return out
}
