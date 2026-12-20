package resilient

import (
	"compress/gzip"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRFC9111StoresFresh404(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNotFound, "no such thing", "Cache-Control", "max-age=60"))
	hc, _, clk := semClient(NewMemoryCache(10), WithFreshness())
	resp, _ := send(t, hc, http.MethodGet, url+"/x")
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	clk.advance(10 * time.Second)

	resp, body := send(t, hc, http.MethodGet, url+"/x")
	require.Equal(t, 1, s.hits(), "a fresh 404 must be served from the cache")
	require.True(t, FromCache(resp), "want a cache answer")
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Equal(t, "404 Not Found", resp.Status)
	assert.Equal(t, "no such thing", body)
	assert.Equal(t, CacheStatusHit, resp.Header.Get(HeaderXCache))
}

func TestRFC9111Revalidates404WithValidator(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNotFound, "gone", "ETag", `"n"`))
	hc, _, _ := semClient(NewMemoryCache(10))
	send(t, hc, http.MethodGet, url+"/x")
	resp, body := send(t, hc, http.MethodGet, url+"/x")
	require.Equal(t, []string{"GET /x ", `GET /x "n"`}, s.requests(), "want a revalidation with the 404's ETag")
	require.True(t, FromCache(resp), "a 304 must be answered with the stored 404")
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Equal(t, "gone", body)
}

func TestRFC9111Storable404Replaces200(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "here", "ETag", `"a"`))
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	send(t, hc, http.MethodGet, url+"/x")
	s.set(reply(http.StatusNotFound, "gone", "ETag", `"n"`))

	resp, _ := send(t, hc, http.MethodGet, url+"/x")
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	stored, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
	require.True(t, ok, "the 404 must replace the stored 200, not just delete it")
	assert.Equal(t, http.StatusNotFound, stored.StatusCode)
	resp, body := send(t, hc, http.MethodGet, url+"/x")
	assert.Equal(t, `GET /x "n"`, s.requests()[2], "want the 404's validator")
	assert.True(t, FromCache(resp))
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Equal(t, "gone", body)
}

func TestRFC9111StatusStorability(t *testing.T) {
	testCases := []struct {
		name   string
		code   int
		header []string
		stored bool
	}{
		{"500 with max-age", http.StatusInternalServerError, []string{"Cache-Control", "max-age=60"}, true},
		{"302 with Expires", http.StatusFound, []string{"Location", "/y", "Expires", "Thu, 01 Jan 2099 00:00:00 GMT"}, true},
		{"204 with max-age", http.StatusNoContent, []string{"Cache-Control", "max-age=60"}, true},
		{"301 with an ETag", http.StatusMovedPermanently, []string{"Location", "/y", "ETag", `"r"`}, true},
		{"410 with Last-Modified", http.StatusGone, []string{"Last-Modified", lastMod}, true},
		{"501 with an ETag", http.StatusNotImplemented, []string{"ETag", `"r"`}, true},
		{"500 with only an ETag", http.StatusInternalServerError, []string{"ETag", `"r"`}, false},
		{"418 with only an ETag", http.StatusTeapot, []string{"ETag", `"r"`}, false},
		{"403 with public and an ETag", http.StatusForbidden, []string{"ETag", `"r"`, "Cache-Control", "public"}, true},
		{"302 with private and an ETag", http.StatusFound, []string{"Location", "/y", "ETag", `"r"`, "Cache-Control", "private"}, false},
		{"404 with no-store", http.StatusNotFound, []string{"Cache-Control", "max-age=60, no-store"}, false},
		{"404 with Set-Cookie", http.StatusNotFound, []string{"Cache-Control", "max-age=60", "Set-Cookie", "a=b"}, false},
		{"404 with Vary: *", http.StatusNotFound, []string{"Cache-Control", "max-age=60", "Vary", "*"}, false},
		{"206 with max-age", http.StatusPartialContent, []string{"Cache-Control", "max-age=60", "Content-Range", "bytes 0-1/4"}, false},
		{"299 with max-age and must-understand", 299, []string{"Cache-Control", "max-age=60, must-understand"}, false},
		{"299 with max-age", 299, []string{"Cache-Control", "max-age=60"}, true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			body := "body"
			if tc.code == http.StatusNoContent {
				body = ""
			}

			_, url := newScripted(t, reply(tc.code, body, tc.header...))
			cache := NewMemoryCache(10)
			hc, _, _ := semClient(cache, WithFreshness())
			hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			send(t, hc, http.MethodGet, url+"/x")
			stored, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
			require.Equal(t, tc.stored, ok, "stored")

			if ok {
				assert.Equal(t, tc.code, stored.StatusCode)
			}
		})
	}
}

func TestRFC9111Unstorable5xxKeepsStored200(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "here", "ETag", `"a"`))
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	send(t, hc, http.MethodGet, url+"/x")
	s.set(reply(http.StatusServiceUnavailable, "down"))
	send(t, hc, http.MethodGet, url+"/x")
	stored, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
	require.True(t, ok)
	assert.Equal(t, http.StatusOK, stored.StatusCode)
}

func TestRFC9111Cached204HasNoContentLength(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNoContent, "", "Cache-Control", "max-age=60"))
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	send(t, hc, http.MethodGet, url+"/x")
	resp, body := send(t, hc, http.MethodGet, url+"/x")
	require.Equal(t, 1, s.hits())
	require.True(t, FromCache(resp))
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.Empty(t, body)
	assert.Empty(t, resp.Header.Values(HeaderContentLength), "a 204 carries no Content-Length")
}

func TestRFC9111RangeServedOnlyFrom200(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNotFound, "gone!", "ETag", `"n"`, "Cache-Control", "max-age=60"))
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	send(t, hc, http.MethodGet, url+"/x")
	resp, body := send(t, hc, http.MethodGet, url+"/x", "Range", "bytes=0-1")
	require.Equal(t, []string{"GET /x ", "GET /x "}, s.requests(), "a Range request must pass a stored 404 by, unvalidated")
	assert.False(t, FromCache(resp))
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.Equal(t, "gone!", body)
}

func TestRFC9111CachedRedirectFollowed(t *testing.T) {
	s, url := newScripted(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/old" {
			w.Header().Set("Cache-Control", "max-age=60")
			http.Redirect(w, r, "/new", http.StatusMovedPermanently)

			return
		}

		reply(http.StatusOK, "new place", "Cache-Control", "max-age=60")(w, r)
	})
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
			before := s.hits()
			resp, err := p.get(c, newReq(t, url+"/old"))
			require.NoError(t, err)
			readAndClose(t, resp)
			require.Equal(t, 2, s.hits()-before)
			resp, err = p.get(c, newReq(t, url+"/old"))
			require.NoError(t, err)
			body := readAndClose(t, resp)
			require.Equal(t, 2, s.hits()-before, "both hops must be answered by the cache")
			assert.True(t, FromCache(resp))
			assert.Equal(t, "new place", body)
			assert.Equal(t, "/new", resp.Request.URL.Path)
		})
	}
}

func TestRFC9111CachedRedirectKeepsRedirectSafety(t *testing.T) {
	for _, p := range redirectPaths {
		t.Run(p.name, func(t *testing.T) {
			m := newMultiHost(t, map[string]http.HandlerFunc{"a.test/start": func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Cache-Control", "max-age=60")
				http.Redirect(w, r, "http://b.test/obj", http.StatusMovedPermanently)
			}})

			var asked int

			c := m.client(WithETagCache(NewMemoryCache(10), WithFreshness()),
				WithRedirectPolicy(func(*http.Request, []*http.Request) error { asked++; return nil }))

			for range 2 {
				req := newReq(t, "http://a.test/start")
				req.Header.Set("Authorization", "Basic x")
				sendOK(t, p.get, c, req)
			}

			wantTrail(t, m.take(), "Authorization",
				"a.test/start Authorization=Basic x", "b.test/obj Authorization=", "b.test/obj Authorization=")
			assert.Equal(t, 2, asked, "RedirectPolicy must be asked about a cached redirect too")
		})
	}
}

func TestRFC9111Cached501NotRetriedFromCache(t *testing.T) {
	t.Run("501 with a body", func(t *testing.T) {
		s, url := newScripted(t, reply(http.StatusNotImplemented, "nope", "Cache-Control", "max-age=60"))
		cb := &recordingBreaker{}

		var infos []AttemptInfo

		c := fastClient(WithRetryMax(2), WithCircuitBreaker(cb),
			WithAttemptHook(func(_ context.Context, info AttemptInfo) { infos = append(infos, info) }),
			WithCheckRetry(func(ctx context.Context, resp *http.Response, err error) (bool, error) {
				return resp != nil && resp.StatusCode == http.StatusNotImplemented, nil
			}),
			WithErrorHandler(PassthroughErrorHandler),
			WithETagCache(NewMemoryCache(10), WithFreshness()))
		resp, err := fastClient(WithETagCache(c.HTTPClient.Transport.(*cacheTransport).cache, WithFreshness())).Get(url + "/x")
		require.NoError(t, err)
		readAndClose(t, resp)
		require.Equal(t, 1, s.hits())

		resp, err = c.Get(url + "/x")
		require.NoError(t, err)
		readAndClose(t, resp)
		require.Len(t, infos, 3)
		assert.True(t, infos[0].FromCache, "the first attempt is the cached 501")
		assert.False(t, infos[0].Sent)
		assert.ErrorIs(t, cb.outcomes()[0].err, ErrRequestNotSent, "a cached 501 says nothing about the server")
		assert.True(t, infos[1].Sent, "a retry of a cache answer must go to the origin")
		assert.True(t, infos[2].Sent, "a retry of a cache answer must go to the origin")
		assert.Equal(t, 3, s.hits(), "the retries must reach the origin, not loop on the cached 501")
	})

	for _, tc := range []struct {
		name string
		code int
		body string
	}{
		{"503 with Content-Length: 0", http.StatusServiceUnavailable, ""},
		{"503 with a body", http.StatusServiceUnavailable, "busy"},
		{"429 with a body", http.StatusTooManyRequests, "slow down"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var n atomic.Int32

			_, url := newScripted(t, func(w http.ResponseWriter, r *http.Request) {
				if n.Add(1) == 1 {
					reply(tc.code, tc.body, "Cache-Control", "max-age=60")(w, r)
					return
				}

				reply(http.StatusOK, "ok", "Cache-Control", "max-age=60")(w, r)
			})
			cache := NewMemoryCache(10)
			c := fastClient(WithRetryMax(1), WithETagCache(cache, WithFreshness()))
			resp, err := c.Get(url + "/x")
			require.NoError(t, err, "the retry must not be answered with the response it retries")
			assert.Equal(t, "ok", readAndClose(t, resp))
			assert.Equal(t, int32(2), n.Load())
			stored, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
			require.True(t, ok)
			assert.Equal(t, http.StatusOK, stored.StatusCode)
		})
	}
}

func TestRFC9111RetryRevalidatesStored200(t *testing.T) {
	var n atomic.Int32

	s, url := newScripted(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		reply(http.StatusOK, "hello", "ETag", `"a"`, "Cache-Control", "max-age=0")(w, r)
	})
	c := fastClient(WithRetryMax(1), WithETagCache(NewMemoryCache(10), WithFreshness()))
	resp, err := c.Get(url + "/x")
	require.NoError(t, err)
	readAndClose(t, resp)
	resp, err = c.Get(url + "/x")
	require.NoError(t, err)
	assert.Equal(t, "hello", readAndClose(t, resp))
	assert.True(t, FromCache(resp), "the retry revalidates the stored 200")
	assert.Equal(t, []string{"GET /x ", `GET /x "a"`, `GET /x "a"`}, s.requests())
}

func TestRFC9111BreakerSeesRevalidated200(t *testing.T) {
	_, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`))
	cb := NewCircuitBreaker(WithFailureThreshold(2), WithFailurePredicate(func(_ *http.Request, resp *http.Response, err error) bool {
		return err != nil || resp.StatusCode < 200 || resp.StatusCode > 299
	}))

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithETagCache(NewMemoryCache(10)))
	for range 5 {
		resp, err := c.Get(url + "/x")
		require.NoError(t, err)
		readAndClose(t, resp)
	}

	assert.Equal(t, CircuitClosed, cb.State(url), "a revalidated 200 must reach the breaker as the 200")
}

func TestRFC9111Cached501DefaultPolicyServedOnce(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNotImplemented, "nope", "Cache-Control", "max-age=60"))
	cb := NewCircuitBreaker(WithFailureThreshold(2))

	c := fastClient(WithRetryMax(3), WithCircuitBreaker(cb), WithETagCache(NewMemoryCache(10), WithFreshness()))
	for range 3 {
		resp, err := c.Get(url + "/x")
		require.NoError(t, err)
		require.Equal(t, http.StatusNotImplemented, resp.StatusCode)
		readAndClose(t, resp)
	}

	require.Equal(t, 1, s.hits())
	assert.Equal(t, CircuitClosed, cb.State(url), "only the 501 from the network counts as a failure")
}

func TestRFC9111RevalidatedCached5xxTellsBreakerThe304(t *testing.T) {
	_, url := newScripted(t, reply(http.StatusNotImplemented, "nope", "ETag", `"e"`))
	cb := &recordingBreaker{}

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(cb), WithETagCache(NewMemoryCache(10)))
	for range 2 {
		resp, err := c.Get(url + "/x")
		require.NoError(t, err)
		readAndClose(t, resp)
	}

	got := cb.outcomes()
	require.Len(t, got, 2)
	assert.Equal(t, http.StatusNotImplemented, got[0].status, "first fetch")
	assert.Equal(t, http.StatusNotModified, got[1].status, "revalidation: the server answered 304")
}

func TestRFC9111StaleIfErrorAndNon200(t *testing.T) {
	testCases := []struct {
		name      string
		cc        string
		wantStale bool
	}{
		{"client default only", "max-age=1", false},
		{"response's stale-if-error", "max-age=1, stale-if-error=3600", true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s, url := newScripted(t, reply(http.StatusNotFound, "gone", "ETag", `"n"`, "Cache-Control", tc.cc))
			hc, _, clk := semClient(NewMemoryCache(10), WithFreshness(), WithStaleIfError(time.Hour))
			send(t, hc, http.MethodGet, url+"/x")
			clk.advance(10 * time.Second)
			s.set(reply(http.StatusServiceUnavailable, "down"))

			resp, _ := send(t, hc, http.MethodGet, url+"/x")
			if tc.wantStale {
				assert.True(t, IsStale(resp))
				assert.Equal(t, http.StatusNotFound, resp.StatusCode)
			} else {
				assert.False(t, FromCache(resp))
				assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
			}
		})
	}
}

func TestRFC9111PurgeAndInvalidateNon200(t *testing.T) {
	_, url := newScripted(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		reply(http.StatusNotFound, "gone", "ETag", `"n"`)(w, r)
	})
	cache := NewMemoryCache(10)
	c := fastClient(WithETagCache(cache))
	key := DefaultCacheKey(getReq(t, url+"/x"))
	fill := func() {
		resp, err := c.Get(url + "/x")
		require.NoError(t, err)
		readAndClose(t, resp)
		_, ok := mustGet(t, cache, key)
		require.True(t, ok, "the 404 was not stored")
	}
	fill()
	require.NoError(t, c.PurgeCache(getReq(t, url+"/x")))
	_, ok := mustGet(t, cache, key)
	require.False(t, ok, "PurgeCache left the 404")
	fill()

	resp, err := c.Post(url+"/x", "", nil)
	require.NoError(t, err)
	readAndClose(t, resp)
	_, ok = mustGet(t, cache, key)
	require.False(t, ok, "a POST left the 404")
}

func TestRFC9111Non200RoundTripsThroughBackends(t *testing.T) {
	disk, err := NewDiskCache(t.TempDir(), 1<<20)
	require.NoError(t, err)

	backends := map[string]Cache{"memory": NewMemoryCache(10), "disk": disk, "redis": NewRedisCache(newFakeRedis())}
	for name, c := range backends {
		t.Run(name, func(t *testing.T) {
			want := fullEntry()
			want.StatusCode = http.StatusMovedPermanently
			require.NoError(t, c.Set(context.Background(), "k", want))
			got, ok := mustGet(t, c, "k")
			require.True(t, ok)
			assertSameEntry(t, got, want)
		})
	}
}

func TestRFC9111DecodesEntryOfEarlierRelease(t *testing.T) {
	meta := `{"keyHash":"` + hashCacheKey("k") + `","etag":"\"v\"","statusCode":200,"storedAt":"2025-01-01T00:00:00Z",` +
		`"requestTime":"2025-01-01T00:00:00Z"}`
	got, err := DecodeCachedResponse("k", codecFrame(t, -1, []byte(meta), []byte("old")))
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, got.StatusCode)
	assert.Equal(t, "old", string(got.Body))
	assert.False(t, got.MarkedStale)
}

func TestRFC9111MaxStale(t *testing.T) {
	testCases := []struct {
		name      string
		cc        string
		opts      []CacheOption
		reqCC     string
		wantStale bool
	}{
		{"any staleness", "max-age=10", []CacheOption{WithFreshness()}, "max-stale", true},
		{"within the bound", "max-age=10", []CacheOption{WithFreshness()}, "max-stale=15", true},
		{"past the bound", "max-age=10", []CacheOption{WithFreshness()}, "max-stale=5", false},
		{"invalid value", "max-age=10", []CacheOption{WithFreshness()}, "max-stale=x", false},
		{"empty value", "max-age=10", []CacheOption{WithFreshness()}, "max-stale=", false},
		{"without WithFreshness", "max-age=10", nil, "max-stale", false},
		{"must-revalidate", "max-age=10, must-revalidate", []CacheOption{WithFreshness()}, "max-stale", false},
		{"response no-cache", "no-cache", []CacheOption{WithFreshness()}, "max-stale", false},
		{"request no-cache", "max-age=10", []CacheOption{WithFreshness()}, "max-stale, no-cache", false},
		{"request max-age too low", "max-age=10", []CacheOption{WithFreshness()}, "max-stale, max-age=15", false},
		{"request max-age high enough", "max-age=10", []CacheOption{WithFreshness()}, "max-stale, max-age=30", true},
		{"min-fresh", "max-age=10", []CacheOption{WithFreshness()}, "max-stale, min-fresh=1", false},
		{"only-if-cached without WithFreshness", "max-age=10", nil, "max-stale, only-if-cached", true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s, url := newScripted(t, reply(http.StatusOK, "body", "ETag", `"a"`, "Cache-Control", tc.cc))
			hc, _, clk := semClient(NewMemoryCache(10), tc.opts...)
			send(t, hc, http.MethodGet, url+"/x")
			clk.advance(20 * time.Second)

			resp, body := send(t, hc, http.MethodGet, url+"/x", "Cache-Control", tc.reqCC)
			if tc.wantStale {
				require.Equal(t, 1, s.hits(), "want the stale entry, without the network")
				assert.True(t, IsStale(resp))
				assert.Equal(t, CacheStatusStale, resp.Header.Get(HeaderXCache))
				assert.Equal(t, "20", resp.Header.Get(HeaderAge))
				assert.Equal(t, "body", body)
			} else {
				assert.False(t, IsStale(resp), "max-stale must not apply")
			}
		})
	}
}

func TestRFC9111OnlyIfCachedWithoutMaxStaleStill504(t *testing.T) {
	_, url := newScripted(t, reply(http.StatusOK, "body", "ETag", `"a"`, "Cache-Control", "max-age=10"))
	hc, _, clk := semClient(NewMemoryCache(10))
	send(t, hc, http.MethodGet, url+"/x")
	clk.advance(20 * time.Second)

	resp, _ := send(t, hc, http.MethodGet, url+"/x", "Cache-Control", "only-if-cached")
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)
}

func TestRFC9111MaxStaleOfferedOffline(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "body", "ETag", `"a"`, "Cache-Control", "max-age=0"))
	cache := NewMemoryCache(10)
	resp, err := fastClient(WithETagCache(cache, WithFreshness())).Get(url + "/x")
	require.NoError(t, err)
	readAndClose(t, resp)

	c := fastClient(WithRetryMax(0), WithCircuitBreaker(refusingBreaker{}), WithETagCache(cache, WithFreshness()))
	req, _ := NewRequest(http.MethodGet, url+"/x", nil)
	req.Header.Set("Cache-Control", "max-stale")
	resp, err = c.DoRequest(req)
	require.NoError(t, err, "a refused request with max-stale must be answered with the stale entry")
	readAndClose(t, resp)
	assert.True(t, IsStale(resp))
	assert.Equal(t, 1, s.hits())
}

func TestRFC9111HeadAnsweredFromStoredGet(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`, "Cache-Control", "max-age=60"))
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	send(t, hc, http.MethodGet, url+"/x")
	resp, body := send(t, hc, http.MethodHead, url+"/x")
	require.Equal(t, 1, s.hits(), "a HEAD must be answered from the fresh GET")
	require.True(t, FromCache(resp))
	assert.Equal(t, CacheStatusHit, resp.Header.Get(HeaderXCache))
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, body)
	assert.Equal(t, "5", resp.Header.Get(HeaderContentLength), "the GET's length")
	assert.Equal(t, http.NoBody, resp.Body)
}

func TestRFC9111HeadAnsweredWithStored404(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusNotFound, "gone", "Cache-Control", "max-age=60"))
	hc, _, _ := semClient(NewMemoryCache(10), WithFreshness())
	send(t, hc, http.MethodGet, url+"/x")
	resp, _ := send(t, hc, http.MethodHead, url+"/x")
	require.Equal(t, 1, s.hits())
	assert.True(t, FromCache(resp))
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestRFC9111HeadNotStored(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`, "Cache-Control", "max-age=60"))
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache, WithFreshness())
	send(t, hc, http.MethodHead, url+"/x")
	require.Equal(t, 0, entryCount(cache), "a HEAD response must not be stored")
	resp, body := send(t, hc, http.MethodGet, url+"/x")
	assert.False(t, FromCache(resp))
	assert.Equal(t, "hello", body)
	assert.Equal(t, []string{"HEAD /x ", "GET /x "}, s.requests())
}

func TestRFC9111HeadRevalidatesStoredGet(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`))
	hc, _, _ := semClient(NewMemoryCache(10))
	send(t, hc, http.MethodGet, url+"/x")
	resp, body := send(t, hc, http.MethodHead, url+"/x")
	require.Equal(t, []string{"GET /x ", `HEAD /x "a"`}, s.requests(), "want a conditional HEAD")
	assert.True(t, FromCache(resp), "a 304 must be answered from the stored GET")
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, body)
}

func TestRFC9111HeadFreshensStoredGet(t *testing.T) {
	const (
		updated = iota
		markedStale
		untouched
		deleted
	)

	testCases := []struct {
		name    string
		get     []string
		head    []string
		outcome int
	}{
		{"same length", nil, []string{"Cache-Control", "max-age=60", "X-Version", "2"}, updated},
		{"weakly matching ETag", []string{"ETag", `W/"v"`}, []string{"Cache-Control", "max-age=60", "X-Version", "2", "ETag", `"v"`}, updated},
		{"other length", nil, []string{"Cache-Control", "max-age=60", "X-Version", "2", "X-Len", "9"}, markedStale},
		{"new ETag", nil, []string{"Cache-Control", "max-age=60", "X-Version", "2", "ETag", `"b"`}, markedStale},
		{"no validator or length", nil, []string{"Cache-Control", "max-age=60", "X-Version", "2", "X-Len", "none"}, untouched},
		{"no-store", nil, []string{"Cache-Control", "no-store, max-age=60", "X-Version", "2"}, deleted},
		{"Vary: *", nil, []string{"Cache-Control", "max-age=60", "X-Version", "2", "Vary", "*"}, deleted},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s, url := newScripted(t, reply(http.StatusOK, "hello", append([]string{"Cache-Control", "max-age=1", "X-Version", "1"}, tc.get...)...))
			cache := NewMemoryCache(10)
			hc, _, clk := semClient(cache, WithFreshness(), WithStaleIfError(time.Hour))
			send(t, hc, http.MethodGet, url+"/x")
			clk.advance(5 * time.Second)
			s.set(func(w http.ResponseWriter, r *http.Request) {
				for i := 0; i+1 < len(tc.head); i += 2 {
					w.Header().Set(tc.head[i], tc.head[i+1])
				}

				switch l := w.Header().Get("X-Len"); l {
				case "":
					w.Header().Set(HeaderContentLength, "5")
				case "none":
				default:
					w.Header().Set(HeaderContentLength, l)
				}
			})

			resp, _ := send(t, hc, http.MethodHead, url+"/x")
			require.Equal(t, 2, s.hits(), "a stale entry: the HEAD goes to the origin")
			assert.Equal(t, tc.outcome == updated, FromCache(resp), "a HEAD that freshened the entry is answered from it")
			key := DefaultCacheKey(getReq(t, url+"/x"))
			stored, ok := mustGet(t, cache, key)

			switch tc.outcome {
			case deleted:
				require.False(t, ok, "a HEAD with no-store or Vary: * must not leave a freshened entry")
				return
			case untouched:
				require.True(t, ok)
				assert.Equal(t, "1", stored.Header.Get("X-Version"))
				assert.False(t, stored.MarkedStale)

				return
			case markedStale:
				require.True(t, ok, "RFC 9111 §4.3.5: a contradicted entry is considered stale, not deleted")
				assert.True(t, stored.MarkedStale)
				assert.Equal(t, "1", stored.Header.Get("X-Version"))
				s.set(reply(http.StatusServiceUnavailable, ""))

				resp, body := send(t, hc, http.MethodGet, url+"/x")
				assert.True(t, IsStale(resp), "a stale entry may still be served by stale-if-error")
				assert.Equal(t, "hello", body)

				return
			}

			require.True(t, ok)
			assert.Equal(t, "2", stored.Header.Get("X-Version"))
			assert.Equal(t, "hello", string(stored.Body))
			resp, body := send(t, hc, http.MethodGet, url+"/x")
			assert.True(t, FromCache(resp), "the freshened GET must be fresh")
			assert.Equal(t, "hello", body)
			assert.Equal(t, "2", resp.Header.Get("X-Version"))
		})
	}
}

func TestRFC9111HeadCodingDependentETag(t *testing.T) {
	testCases := []struct {
		name              string
		vary              bool
		gzipTag, plainTag string
		hits              int
	}{
		{"nginx, freshened", true, `W/"v1"`, `"v1"`, 2},
		{"Apache, freshened", false, `"x-gzip"`, `"x"`, 2},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s, url := newScripted(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.vary {
					w.Header().Set("Vary", "Accept-Encoding")
				}

				w.Header().Set("Cache-Control", "max-age=1")

				etag := tc.plainTag
				if r.Header.Get("Accept-Encoding") == "gzip" {
					etag = tc.gzipTag
				}

				w.Header().Set("ETag", etag)

				if r.Header.Get("If-None-Match") == etag {
					w.WriteHeader(http.StatusNotModified)
					return
				}

				if etag == tc.gzipTag {
					w.Header().Set("Content-Encoding", "gzip")
					gz := gzip.NewWriter(w)
					_, _ = io.WriteString(gz, "hello hello hello")
					gz.Close()

					return
				}

				w.Header().Set("Content-Length", "17")

				if r.Method != http.MethodHead {
					_, _ = io.WriteString(w, "hello hello hello")
				}
			})
			hc, _, clk := semClient(NewMemoryCache(10), WithFreshness())
			send(t, hc, http.MethodGet, url+"/x")
			clk.advance(5 * time.Second)
			send(t, hc, http.MethodHead, url+"/x")
			resp, body := send(t, hc, http.MethodGet, url+"/x")
			assert.True(t, FromCache(resp), "a HEAD with the identity coding's ETag must not drop the decoded GET")
			assert.Equal(t, "hello hello hello", body)
			assert.Equal(t, tc.hits, s.hits())

			if tc.hits == 3 {
				assert.Equal(t, `GET /x `+tc.gzipTag, s.requests()[2], "revalidated with the stored ETag")
			}
		})
	}
}

func TestRFC9111RefreshWithNoStoreDeletes(t *testing.T) {
	for _, hdr := range [][]string{{"Cache-Control", "no-store"}, {"Vary", "*"}} {
		t.Run(hdr[1], func(t *testing.T) {
			s, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`, "Cache-Control", "max-age=1"))
			cache := NewMemoryCache(10)
			hc, _, clk := semClient(cache, WithFreshness())
			send(t, hc, http.MethodGet, url+"/x")
			clk.advance(5 * time.Second)
			s.set(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(hdr[0], hdr[1])
				w.WriteHeader(http.StatusNotModified)
			})

			resp, body := send(t, hc, http.MethodGet, url+"/x")
			assert.True(t, FromCache(resp), "the 304 still answers this request")
			assert.Equal(t, "hello", body)
			_, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
			assert.False(t, ok, "a 304 with no-store or Vary: * must not leave the entry stored")
		})
	}
}

func TestRFC9111HeuristicFractionNaN(t *testing.T) {
	_, rt, _ := semClient(NewMemoryCache(10), WithHeuristicFreshness(math.NaN(), 0))
	assert.Equal(t, defaultHeuristicFraction, rt.heuristic.fraction)
}

func TestRFC9111HeadLeavesOtherStatusesAlone(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`))
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	send(t, hc, http.MethodGet, url+"/x")
	s.set(reply(http.StatusServiceUnavailable, ""))
	send(t, hc, http.MethodHead, url+"/x")
	_, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
	assert.True(t, ok, "a HEAD's 503 neither stores nor removes")
}

func TestRFC9111HeadOnlyIfCached(t *testing.T) {
	_, url := newScripted(t, reply(http.StatusOK, "hello", "ETag", `"a"`, "Cache-Control", "max-age=60"))
	hc, _, _ := semClient(NewMemoryCache(10))
	resp, _ := send(t, hc, http.MethodHead, url+"/x", "Cache-Control", "only-if-cached")
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)
	send(t, hc, http.MethodGet, url+"/x")
	resp, _ = send(t, hc, http.MethodHead, url+"/x", "Cache-Control", "only-if-cached")
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.True(t, FromCache(resp))
}

func TestRFC9111HeadThroughClient(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "Cache-Control", "max-age=60"))
	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
	resp, err := c.Get(url + "/x")
	require.NoError(t, err)
	readAndClose(t, resp)
	resp, err = c.Head(url + "/x")
	require.NoError(t, err)
	readAndClose(t, resp)
	assert.True(t, FromCache(resp))
	assert.Equal(t, 1, s.hits())
}

func TestRFC9111HeuristicFreshness(t *testing.T) {
	date := time.Unix(1_700_000_000, 0).UTC()
	day := 24 * time.Hour

	testCases := []struct {
		name   string
		code   int
		path   string
		header []string
		opts   []CacheOption
		after  time.Duration
		hit    bool
	}{
		{"10% of the age", http.StatusOK, "/x", nil, []CacheOption{WithHeuristicFreshness(0.1, day)}, 9 * time.Hour, true},
		{"past 10% of the age", http.StatusOK, "/x", nil, []CacheOption{WithHeuristicFreshness(0.1, day)}, 11 * time.Hour, false},
		{"other fraction", http.StatusOK, "/x", nil, []CacheOption{WithHeuristicFreshness(0.5, day)}, 11 * time.Hour, true},
		{"capped", http.StatusOK, "/x", nil, []CacheOption{WithHeuristicFreshness(0.5, 10*time.Hour)}, 11 * time.Hour, false},
		{"defaults", http.StatusOK, "/x", nil, []CacheOption{WithHeuristicFreshness(0, 0)}, 9 * time.Hour, true},
		{"not without the option", http.StatusOK, "/x", nil, []CacheOption{WithFreshness()}, time.Hour, false},
		{"404", http.StatusNotFound, "/x", nil, []CacheOption{WithHeuristicFreshness(0.1, day)}, 9 * time.Hour, true},
		{"query", http.StatusOK, "/x?q=1", nil, []CacheOption{WithHeuristicFreshness(0.1, day)}, 9 * time.Hour, true},
		{"explicit max-age", http.StatusOK, "/x", []string{"Cache-Control", "max-age=0"}, []CacheOption{WithHeuristicFreshness(0.1, day)}, time.Hour, false},
		{"invalid Expires", http.StatusOK, "/x", []string{"Expires", "0"}, []CacheOption{WithHeuristicFreshness(0.1, day)}, time.Hour, false},
		{"no-cache", http.StatusOK, "/x", []string{"Cache-Control", "no-cache"}, []CacheOption{WithHeuristicFreshness(0.1, day)}, time.Hour, false},
		{"not heuristically cacheable", http.StatusForbidden, "/x", nil, []CacheOption{WithHeuristicFreshness(0.1, day)}, time.Hour, false},
		{"public", http.StatusForbidden, "/x", []string{"Cache-Control", "public"}, []CacheOption{WithHeuristicFreshness(0.1, day)}, 9 * time.Hour, true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			header := append([]string{
				"Date", date.Format(http.TimeFormat),
				"Last-Modified", date.Add(-100 * time.Hour).Format(http.TimeFormat),
			}, tc.header...)
			s, url := newScripted(t, reply(tc.code, "body", header...))
			hc, rt, clk := semClient(NewMemoryCache(10), tc.opts...)
			clk.t = date
			send(t, hc, http.MethodGet, url+tc.path)
			clk.advance(tc.after)
			resp, _ := send(t, hc, http.MethodGet, url+tc.path)
			assert.True(t, rt.freshness || !tc.hit, "WithHeuristicFreshness implies WithFreshness")

			if tc.hit {
				require.Equal(t, 1, s.hits(), "want a heuristically fresh answer")
				assert.Equal(t, CacheStatusHit, resp.Header.Get(HeaderXCache))
				assert.Equal(t, tc.code, resp.StatusCode)
			} else {
				require.Equal(t, 2, s.hits(), "want the origin asked")
			}
		})
	}
}

func TestRFC9111HeuristicLifetime(t *testing.T) {
	date := time.Unix(1_700_000_000, 0).UTC()
	h := heuristic{fraction: 0.1, max: 24 * time.Hour}
	e := func(code int, kv ...string) *CachedResponse {
		hdr := http.Header{"Date": {date.Format(http.TimeFormat)}}
		for i := 0; i+1 < len(kv); i += 2 {
			hdr.Set(kv[i], kv[i+1])
		}

		return &CachedResponse{StatusCode: code, Header: hdr, StoredAt: date}
	}
	lm := date.Add(-50 * time.Hour).Format(http.TimeFormat)
	assert.Equal(t, 5*time.Hour, lifetime(e(200, "Last-Modified", lm), h))
	assert.Equal(t, 5*time.Hour, lifetime(e(403, "Last-Modified", lm, "Cache-Control", "public"), h), "public")
	assert.Zero(t, lifetime(e(403, "Last-Modified", lm), h), "403 is not heuristically cacheable")
	assert.Zero(t, lifetime(e(200), h), "no Last-Modified")
	assert.Zero(t, lifetime(e(200, "Last-Modified", date.Add(time.Hour).Format(http.TimeFormat)), h), "modified after Date")
	assert.Zero(t, lifetime(e(200, "Last-Modified", lm), heuristic{}), "disabled")
	assert.Zero(t, lifetime(e(200, "Last-Modified", lm, "Cache-Control", "s-maxage=60"), h), "s-maxage is explicit")
	assert.Equal(t, 24*time.Hour, lifetime(e(200, "Last-Modified", date.Add(-1000*time.Hour).Format(http.TimeFormat)), h))
}

func TestRFC9111OnlyIfCachedRetryableAnswerIsFinal(t *testing.T) {
	_, url := newScripted(t, reply(http.StatusServiceUnavailable, "busy", "Cache-Control", "max-age=60"))
	cache := NewMemoryCache(10)
	send(t, &http.Client{Transport: NewCacheTransport(nil, cache, WithFreshness())}, http.MethodGet, url+"/x")

	var infos []AttemptInfo

	c := fastClient(WithRetryMax(3), WithETagCache(cache, WithFreshness()),
		WithAttemptHook(func(_ context.Context, info AttemptInfo) { infos = append(infos, info) }))
	req, _ := NewRequest(http.MethodGet, url+"/x", nil)
	req.Header.Set("Cache-Control", "only-if-cached")
	resp, err := c.DoRequest(req)
	require.NoError(t, err, "a cache answer to only-if-cached is final")
	readAndClose(t, resp)
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.True(t, FromCache(resp))
	require.Len(t, infos, 1, "no retry would change a cache answer that may not reach the network")
}

func TestRFC9111HeadMarksStaleOnce(t *testing.T) {
	s, url := newScripted(t, reply(http.StatusOK, "hello", "Cache-Control", "max-age=1"))
	cache := &setCounter{MemoryCache: NewMemoryCache(10)}
	hc, _, clk := semClient(cache, WithFreshness())
	send(t, hc, http.MethodGet, url+"/x")
	clk.advance(5 * time.Second)
	s.set(reply(http.StatusOK, "longer body", "Cache-Control", "max-age=60"))
	send(t, hc, http.MethodHead, url+"/x")
	stored, ok := mustGet(t, cache, DefaultCacheKey(getReq(t, url+"/x")))
	require.True(t, ok)
	require.True(t, stored.MarkedStale)

	sets := cache.sets.Load()

	send(t, hc, http.MethodHead, url+"/x")
	assert.Equal(t, sets, cache.sets.Load(), "an entry already marked stale is not written again")
}

type scripted struct {
	mu  sync.Mutex
	h   http.HandlerFunc
	log []string
}

func (s *scripted) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.log = append(s.log, r.Method+" "+r.URL.Path+" "+r.Header.Get(HeaderIfNoneMatch))
	h := s.h
	s.mu.Unlock()
	h(w, r)
}

func (s *scripted) set(h http.HandlerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.h = h
}

func (s *scripted) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.log...)
}

func (s *scripted) hits() int { return len(s.requests()) }

func newScripted(t *testing.T, h http.HandlerFunc) (*scripted, string) {
	t.Helper()

	s := &scripted{h: h}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)

	return s, srv.URL
}

func reply(code int, body string, kv ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(kv); i += 2 {
			w.Header().Set(kv[i], kv[i+1])
		}

		if etag := w.Header().Get(HeaderETag); etag != "" && r.Header.Get(HeaderIfNoneMatch) == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		w.Header().Set(HeaderContentLength, strconv.Itoa(len(body)))
		w.WriteHeader(code)

		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, body)
		}
	}
}

func send(t *testing.T, hc *http.Client, method, url string, header ...string) (*http.Response, string) {
	t.Helper()

	req, err := http.NewRequest(method, url, nil)
	require.NoError(t, err)

	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}

	resp, err := hc.Do(req)
	require.NoError(t, err)

	return resp, readAndClose(t, resp)
}

type setCounter struct {
	*MemoryCache
	sets atomic.Int32
}

func (c *setCounter) Set(ctx context.Context, key string, r *CachedResponse) error {
	c.sets.Add(1)
	return c.MemoryCache.Set(ctx, key, r)
}
