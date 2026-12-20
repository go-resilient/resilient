package resilient

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBackgroundRefreshPanicIsRecovered(t *testing.T) {
	var sent atomic.Int32

	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		if sent.Add(1) > 1 {
			panic("transport failed")
		}

		h := http.Header{}
		h.Set(HeaderCacheControl, "max-age=0, stale-while-revalidate=3600")
		h.Set(HeaderETag, `"v"`)

		return &http.Response{
			StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader("ok")), ContentLength: 2,
			Request: req,
		}, nil
	})

	var logs syncBuffer

	ct := NewCacheTransport(next, NewMemoryCache(10), WithStaleWhileRevalidate(0),
		WithCacheLogger(slog.New(slog.NewTextHandler(&logs, nil)))).(*cacheTransport)
	hc := &http.Client{Transport: ct}

	featDo(t, hc, http.MethodGet, "http://example.com/x")
	resp, body := featDo(t, hc, http.MethodGet, "http://example.com/x")
	require.True(t, FromCache(resp), "the stale entry answers")
	require.Equal(t, "ok", body)

	ct.wg.Wait()
	assert.EqualValues(t, 2, sent.Load(), "the refresh was sent")
	assert.Contains(t, logs.String(), "transport failed", "the panic is logged")
}

func TestBackgroundDeletePanicIsRecovered(t *testing.T) {
	var logs syncBuffer

	ct := NewCacheTransport(nil, &panickyCache{Cache: NewMemoryCache(10), deletePanics: true},
		WithCacheLogger(slog.New(slog.NewTextHandler(&logs, nil)))).(*cacheTransport)

	req, err := http.NewRequest(http.MethodGet, "http://example.com/x", nil)
	require.NoError(t, err)

	ct.deleteInBackground(context.Background(), "k", req)
	ct.wg.Wait()

	assert.Contains(t, logs.String(), "backend Delete failed", "the panic is logged")
}

func TestLookupPanicReachesCaller(t *testing.T) {
	cache := &panickyCache{
		Cache:     NewMemoryCache(10),
		getPanics: func(key string) bool { return strings.HasPrefix(key, urlGenerationKeyPrefix) },
	}
	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
	})
	hc := &http.Client{Transport: NewCacheTransport(next, cache)}

	require.Panics(t, func() { _, _ = hc.Get("http://example.com/x") })
}

func TestCachedTokenSourceFetchPanic(t *testing.T) {
	var calls atomic.Int32

	s := NewCachedTokenSource(func(context.Context) (string, time.Time, error) {
		if calls.Add(1) == 1 {
			panic("fetch failed")
		}

		return "tok", time.Time{}, nil
	})

	require.Panics(t, func() { _, _ = s.Token(context.Background(), "") })

	tok, err := s.Token(context.Background(), "")
	require.NoError(t, err)
	assert.Equal(t, "tok", tok)
}

type panickyCache struct {
	Cache
	getPanics    func(key string) bool
	deletePanics bool
}

func (c *panickyCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if c.getPanics != nil && c.getPanics(key) {
		panic("backend Get failed")
	}

	return c.Cache.Get(ctx, key)
}

func (c *panickyCache) Delete(ctx context.Context, key string) error {
	if c.deletePanics {
		panic("backend Delete failed")
	}

	return c.Cache.Delete(ctx, key)
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.String()
}
