package resilient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An unsafe request invalidates every entry stored for its URL, whatever request headers each was stored under (RFC
// 9111 §4.4 invalidates by target URI), on every backend, and for the same-origin Location too.
func TestCacheInvalidationReachesEveryEntryForURL(t *testing.T) {
	for name, newCache := range urlGenBackends() {
		for _, coalesce := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: " coalescing"}[coalesce], func(t *testing.T) {
				o := &featOrigin{status: http.StatusCreated, header: http.Header{}}
				base := newFeatOrigin(t, o)
				o.header.Set(HeaderLocation, "/items/1")

				opts := []CacheOption{WithFreshness()}
				if coalesce {
					opts = append(opts, WithCoalescing())
				}

				hc := featTransport(newCache(t), opts...)

				identities := [][]string{
					nil,
					{HeaderAccept, "application/json"},
					{HeaderAuthorization, "Bearer bob", "Accept-Language", "fr"},
				}
				for _, p := range []string{"/items", "/items/1", "/other"} {
					for _, h := range identities {
						featDo(t, hc, http.MethodGet, base+p, h...)
						resp, _ := featDo(t, hc, http.MethodGet, base+p, h...)
						require.True(t, FromCache(resp), "%s %v primed", p, h)
					}
				}

				featDo(t, hc, http.MethodPost, base+"/items")

				for _, p := range []string{"/items", "/items/1"} {
					for _, h := range identities {
						resp, _ := featDo(t, hc, http.MethodGet, base+p, h...)
						assert.False(t, FromCache(resp), "%s %v must be invalidated", p, h)
						resp, _ = featDo(t, hc, http.MethodGet, base+p, h...)
						assert.True(t, FromCache(resp), "%s %v is stored again after the invalidation", p, h)
					}
				}

				for _, h := range identities {
					resp, _ := featDo(t, hc, http.MethodGet, base+"/other", h...)
					assert.True(t, FromCache(resp), "another URL's entry %v must be kept", h)
				}
			})
		}
	}
}

func TestPurgeCacheReachesEveryEntryForURL(t *testing.T) {
	for name, newCache := range urlGenBackends() {
		t.Run(name, func(t *testing.T) {
			o := &featOrigin{}
			u := newFeatOrigin(t, o) + "/r"
			c := fastClient(WithETagCache(newCache(t), WithFreshness()))
			featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
			featDo(t, c, http.MethodGet, u, HeaderAuthorization, "Bearer alice")

			req, err := http.NewRequest(http.MethodGet, u, nil)
			require.NoError(t, err)
			require.NoError(t, c.PurgeCache(req))

			resp, _ := featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
			assert.False(t, FromCache(resp), "the JSON GET's entry must be purged")
			resp, _ = featDo(t, c, http.MethodGet, u, HeaderAuthorization, "Bearer alice")
			assert.False(t, FromCache(resp), "alice's entry must be purged")
		})
	}
}

func TestCacheInvalidationWithCustomKeyFunc(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	key := func(r *http.Request) string { return "custom " + DefaultCacheKey(r) }
	hc := featTransport(NewMemoryCache(10), WithCacheKeyFunc(key))
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	featDo(t, hc, http.MethodPut, u+"#frag")
	resp, _ := featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	assert.False(t, FromCache(resp))
}

func TestCacheInvalidationAcrossHeadersDuringInFlightGET(t *testing.T) {
	o := &holdOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	c := fastClient(WithETagCache(NewMemoryCache(10), WithFreshness()))
	hold := o.holdNext("de")
	done := goGet(t, c, u, "de")
	recvOrFail(t, o.arrived)

	featDo(t, c, http.MethodPut, u)
	close(hold["de"])
	recvOrFail(t, done)

	resp, _ := featDo(t, c, http.MethodGet, u, "Accept-Language", "de")
	assert.False(t, FromCache(resp), "the response fetched across the PUT must not have been stored")
	assert.Equal(t, 2, o.getsFor("de"))
}

func TestCacheURLGenerationReadFailureIsAMiss(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	cache := &urlGenFailingCache{Cache: NewMemoryCache(10)}
	c := fastClient(WithRetryMax(0), WithETagCache(cache, WithFreshness(), WithStaleIfError(time.Hour)))
	featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
	resp, _ := featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
	require.True(t, FromCache(resp))

	cache.failRecords.Store(true)

	resp, _ = featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
	assert.False(t, FromCache(resp), "an entry whose URL generation can't be checked is not served")
	resp, _ = featDo(t, c, http.MethodHead, u, HeaderAccept, "application/json")
	assert.False(t, FromCache(resp))
	resp, _ = featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json", HeaderCacheControl, "only-if-cached")
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)

	refused := fastClient(WithRetryMax(0), WithCircuitBreaker(refusingBreaker{}),
		WithETagCache(cache, WithFreshness(), WithStaleIfError(time.Hour)))
	req, err := NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)
	req.Header.Set(HeaderAccept, "application/json")
	_, err = refused.DoRequest(req)
	assert.ErrorIs(t, err, ErrCircuitOpen, "a refused attempt is not answered from an unchecked entry")
}

func TestCacheInvalidatedEntryNotServedOffline(t *testing.T) {
	o := &featOrigin{maxAge: "1"}
	u := newFeatOrigin(t, o) + "/r"
	cache := NewMemoryCache(10)
	opts := []CacheOption{WithFreshness(), WithStaleIfError(time.Hour), WithStaleWhileRevalidate(time.Hour)}
	c := fastClient(WithRetryMax(0), WithETagCache(cache, opts...))
	featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
	featDo(t, c, http.MethodPost, u)

	resp, _ := featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json", HeaderCacheControl, "only-if-cached")
	assert.Equal(t, http.StatusGatewayTimeout, resp.StatusCode)

	refused := fastClient(WithRetryMax(0), WithCircuitBreaker(refusingBreaker{}), WithETagCache(cache, opts...))
	req, err := NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)
	req.Header.Set(HeaderAccept, "application/json")
	_, err = refused.DoRequest(req)
	assert.ErrorIs(t, err, ErrCircuitOpen)

	time.Sleep(1100 * time.Millisecond)

	resp, body := featDo(t, c, http.MethodGet, u, HeaderAccept, "application/json")
	assert.False(t, FromCache(resp), "an invalidated entry is not served stale")
	assert.Equal(t, "/r v1 ", body)
}

func TestCacheEntriesWithoutURLGeneration(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	cache := NewMemoryCache(10)
	hc := featTransport(cache)
	featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	req := getReq(t, u)
	req.Header.Set(HeaderAccept, "application/json")
	e, ok := mustGet(t, cache, DefaultCacheKey(req))
	require.True(t, ok)
	rec, ok := mustGet(t, cache, urlGenerationKey(req))
	require.True(t, ok, "the store created the record")
	assert.NotEmpty(t, rec.Generation)
	assert.Zero(t, rec.StatusCode, "a record is never served")
	assert.Equal(t, rec.Generation, e.URLGeneration)
	resp, _ := featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	assert.True(t, FromCache(resp))

	e.URLGeneration = ""
	mustSet(t, cache, DefaultCacheKey(req), e)
	resp, _ = featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	assert.False(t, FromCache(resp), "an entry without a generation is a miss")
	resp, _ = featDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	assert.True(t, FromCache(resp), "and is stored again with one")
}

func TestCacheURLGenerationRecordLost(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	cache := NewMemoryCache(10)
	hc := featTransport(cache)
	featDo(t, hc, http.MethodGet, u)
	resp, _ := featDo(t, hc, http.MethodGet, u)
	require.True(t, FromCache(resp))

	require.NoError(t, cache.Delete(context.Background(), urlGenerationKey(getReq(t, u))))
	resp, _ = featDo(t, hc, http.MethodGet, u)
	assert.False(t, FromCache(resp))
}

func TestRedisCacheRenewsURLGenerationTTL(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	rdb := &expiringAddingRedis{expiringRedis: &expiringRedis{fakeRedis: newFakeRedis()}}
	rc := NewRedisCache(rdb, WithRedisTTL(time.Hour))
	hc := featTransport(rc)
	featDo(t, hc, http.MethodGet, u)
	recKey := rc.redisKey(urlGenerationKey(getReq(t, u)))
	require.Contains(t, rdb.data, recKey)
	assert.Equal(t, []string{recKey}, rdb.added)
	rec := slices.Clone(rdb.data[recKey])
	rdb.ttls[recKey] = time.Minute

	featDo(t, hc, http.MethodGet, u, HeaderAccept, "text/plain")
	assert.Equal(t, []string{recKey, recKey}, rdb.expired)
	assert.Equal(t, time.Hour, rdb.ttls[recKey])
	assert.Equal(t, rec, rdb.data[recKey], "the record's value is never rewritten by a store")
	assert.Equal(t, []string{recKey}, rdb.added, "an existing record is not added again")
}

func TestCacheInvalidationRecordFailureReported(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	boom := errors.New("delete boom")
	cache := &failingDeleteCache{MemoryCache: NewMemoryCache(10)}
	c := fastClient(WithETagCache(cache, WithFreshness()))
	featDo(t, c, http.MethodGet, u)

	cache.deleteErr = boom
	req, err := http.NewRequest(http.MethodGet, u, nil)
	require.NoError(t, err)
	assert.ErrorIs(t, c.PurgeCache(req), boom)
}

func TestCodecURLGeneration(t *testing.T) {
	want := fullEntry()
	want.URLGeneration = "00112233445566778899aabbccddeeff"
	data, err := EncodeCachedResponse("k", want)
	require.NoError(t, err)
	got, err := DecodeCachedResponse("k", data)
	require.NoError(t, err)
	assert.Equal(t, want.URLGeneration, got.URLGeneration)

	meta, err := json.Marshal(map[string]any{"keyHash": hashCacheKey("k"), "statusCode": 200, "etag": `"a"`})
	require.NoError(t, err)
	got, err = DecodeCachedResponse("k", codecFrame(t, -1, meta, []byte("x")))
	require.NoError(t, err)
	assert.Empty(t, got.URLGeneration)
	assert.Equal(t, `"a"`, got.ETag)

	plain, err := EncodeCachedResponse("k", &CachedResponse{StatusCode: 200})
	require.NoError(t, err)
	assert.NotContains(t, string(plain), "urlGeneration", "the member is optional")
}

// An unsafe request invalidates the entries stored for its URL however the URL spells the same origin: the host's
// case and an explicit default port don't matter, for the request's own URL or its Location (RFC 9111 §4.4).
func TestCacheInvalidationNormalisesOrigin(t *testing.T) {
	cases := map[string]struct {
		post, location string
	}{
		"host case":             {post: "http://EXAMPLE.com/x"},
		"default port":          {post: "http://example.com:80/x"},
		"https default port":    {post: "https://example.com:443/x"},
		"Location host case":    {post: "http://example.com/other", location: "http://Example.COM/x"},
		"Location default port": {post: "http://example.com/other", location: "http://example.com:80/x"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var posts atomic.Int32

			next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				h := http.Header{}

				if req.Method == http.MethodPost {
					posts.Add(1)

					if tc.location != "" {
						h.Set(HeaderLocation, tc.location)
					}

					return &http.Response{StatusCode: http.StatusCreated, Header: h, Body: http.NoBody, Request: req}, nil
				}

				h.Set(HeaderCacheControl, "max-age=600")

				body := fmt.Sprintf("v%d", posts.Load())

				return &http.Response{
					StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader(body)),
					ContentLength: int64(len(body)), Request: req,
				}, nil
			})

			hc := &http.Client{Transport: NewCacheTransport(next, NewMemoryCache(100), WithFreshness())}

			get := "http://example.com/x"
			if strings.HasPrefix(tc.post, "https") {
				get = "https://example.com/x"
			}

			featDo(t, hc, http.MethodGet, get)
			resp, body := featDo(t, hc, http.MethodGet, get)
			require.True(t, FromCache(resp), "primed")
			require.Equal(t, "v0", body)

			featDo(t, hc, http.MethodPost, tc.post)

			resp, body = featDo(t, hc, http.MethodGet, get)
			assert.False(t, FromCache(resp), "the entry must be invalidated")
			assert.Equal(t, "v1", body)
		})
	}
}

func TestCacheKeyNormalisesOrigin(t *testing.T) {
	cases := map[string]struct{ first, second string }{
		"host case":          {"http://example.com/x", "http://EXAMPLE.com/x"},
		"default port":       {"http://example.com/x", "http://example.com:80/x"},
		"https default port": {"https://example.com/x", "https://example.com:443/x"},
		"scheme case":        {"http://example.com/x", "HTTP://example.com/x"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32

			next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				hits.Add(1)

				h := http.Header{}
				h.Set(HeaderCacheControl, "max-age=600")

				return &http.Response{
					StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader("ok")), ContentLength: 2,
					Request: req,
				}, nil
			})

			hc := &http.Client{Transport: NewCacheTransport(next, NewMemoryCache(100), WithFreshness())}

			featDo(t, hc, http.MethodGet, tc.first)
			resp, _ := featDo(t, hc, http.MethodGet, tc.second)
			assert.True(t, FromCache(resp), "the second spelling is a hit")
			assert.EqualValues(t, 1, hits.Load(), "origin requests")
		})
	}
}

func TestDefaultCacheKeyOfNormalURLUnchanged(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://example.com:8080/x?q=1", nil)
	require.NoError(t, err)

	require.Equal(t, "GET http://example.com:8080/x?q=1", DefaultCacheKey(req))
}

func urlGenBackends() map[string]func(t *testing.T) Cache {
	return map[string]func(t *testing.T) Cache{
		"memory": func(*testing.T) Cache { return NewMemoryCache(100) },
		"disk": func(t *testing.T) Cache {
			d, err := NewDiskCache(t.TempDir(), 0)
			require.NoError(t, err)

			return d
		},
		"redis": func(*testing.T) Cache { return NewRedisCache(newFakeRedis()) },
	}
}

type urlGenFailingCache struct {
	Cache
	failRecords atomic.Bool
}

func (c *urlGenFailingCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if c.failRecords.Load() && strings.HasPrefix(key, urlGenerationKeyPrefix) {
		return nil, false, errors.New("record get boom")
	}

	return c.Cache.Get(ctx, key)
}

type expiringAddingRedis struct {
	*expiringRedis
	added []string
}

func (f *expiringAddingRedis) SetNX(ctx context.Context, key string, v []byte, ttl time.Duration) (bool, error) {
	ok, err := (&addingRedis{fakeRedis: f.fakeRedis}).SetNX(ctx, key, v, ttl)
	if ok {
		f.mu.Lock()
		f.added = append(f.added, key)
		f.mu.Unlock()
	}

	return ok, err
}

func entryCount(m *MemoryCache) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	n := 0

	for k := range m.items {
		if !strings.HasPrefix(k, urlGenerationKeyPrefix) {
			n++
		}
	}

	return n
}

func seedEntry(t *testing.T, c Cache, rawURL, key string, e *CachedResponse) {
	t.Helper()
	recKey := urlGenerationKey(getReq(t, rawURL))

	rec, ok := mustGet(t, c, recKey)
	if !ok {
		rec = &CachedResponse{Generation: newGeneration()}
		mustSet(t, c, recKey, rec)
	}

	stamped := *e
	stamped.URLGeneration = rec.Generation
	mustSet(t, c, key, &stamped)
}
