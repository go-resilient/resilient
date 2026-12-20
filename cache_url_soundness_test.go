package resilient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheSoundnessMemoryLRU(t *testing.T) {
	for _, n := range []int{1, 3, 8, 40} {
		for seed := range int64(3) {
			runSoundness(t, NewMemoryCache(n), nil, seed, 800)
		}
	}
}

func TestCacheSoundnessDisk(t *testing.T) {
	for _, maxBytes := range []int64{600, 4000} {
		for seed := range int64(2) {
			dir := t.TempDir()
			open := func() Cache {
				d, err := NewDiskCache(dir, maxBytes)
				require.NoError(t, err)

				return d
			}
			runSoundness(t, open(), open, seed, 500)
		}
	}
}

func TestCacheSoundnessRandomEviction(t *testing.T) {
	for seed := range int64(6) {
		runSoundness(t, &randomEvict{MemoryCache: NewMemoryCache(0), rng: rand.New(rand.NewSource(seed)), n: 12}, nil,
			seed, 1500)
	}
}

func TestCacheConcurrentSoundness(t *testing.T) {
	for _, tc := range []struct {
		name string
		mk   func(t *testing.T) Cache
		opts []CacheOption
	}{
		{"memory 3", func(*testing.T) Cache { return NewMemoryCache(3) }, nil},
		{"memory 50", func(*testing.T) Cache { return NewMemoryCache(50) }, nil},
		{"memory 50 coalescing", func(*testing.T) Cache { return NewMemoryCache(50) }, []CacheOption{WithCoalescing()}},
		{"disk", func(t *testing.T) Cache {
			d, err := NewDiskCache(t.TempDir(), 3000)
			require.NoError(t, err)

			return d
		}, nil},
		{"redis", func(*testing.T) Cache { return NewRedisCache(&addingRedis{fakeRedis: newFakeRedis()}) }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, base := newVerOrigin(t)
			tr := &http.Transport{MaxIdleConnsPerHost: 64}
			t.Cleanup(tr.CloseIdleConnections)
			hc := &http.Client{Transport: NewCacheTransport(tr, tc.mk(t), append([]CacheOption{WithFreshness()}, tc.opts...)...)}
			paths := []string{"/a", "/va"}
			hdrs := [][2]string{{"", ""}, {HeaderAccept, "application/json"}, {"Accept-Language", "de"}, {"Accept-Language", "fr"}}

			var mu sync.Mutex

			completed := map[string]int{}

			var wg sync.WaitGroup
			for g := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()

					rng := rand.New(rand.NewSource(int64(g)))
					for range 300 {
						p := paths[rng.Intn(len(paths))]
						h := hdrs[rng.Intn(len(hdrs))]

						method := http.MethodGet
						if rng.Intn(12) == 0 {
							method = http.MethodPost
						}

						mu.Lock()
						floor := completed[p]
						mu.Unlock()

						req, err := http.NewRequest(method, base+p, nil)
						if !assert.NoError(t, err) {
							return
						}

						if h[0] != "" {
							req.Header.Set(h[0], h[1])
						}

						resp, err := hc.Do(req)
						if !assert.NoError(t, err) {
							return
						}

						b, _ := io.ReadAll(resp.Body)
						resp.Body.Close()

						v, _ := strconv.Atoi(string(b))
						if method == http.MethodPost {
							mu.Lock()
							completed[p] = max(completed[p], v)
							mu.Unlock()
						} else if !assert.GreaterOrEqual(t, v, floor, "GET %s %v after the POST to v%d (FromCache %v)",
							p, h, floor, FromCache(resp)) {
							return
						}
					}
				}()
			}

			wg.Wait()
		})
	}
}

func TestCacheLookupEvictionWindow(t *testing.T) {
	o, base := newVerOrigin(t)
	mem := NewMemoryCache(4)
	hc := &hookCache{Cache: mem}
	c := &http.Client{Transport: NewCacheTransport(nil, hc, WithFreshness())}
	verDo(t, c, http.MethodGet, base+"/a", HeaderAccept, "application/json")
	verDo(t, c, http.MethodPost, base+"/a")
	verDo(t, c, http.MethodGet, base+"/b")
	verDo(t, c, http.MethodGet, base+"/c")

	var once sync.Once

	hook := func(k string) {
		if strings.Contains(k, "/a") {
			once.Do(func() { _ = mem.Set(context.Background(), "other", &CachedResponse{StatusCode: http.StatusOK}) })
		}
	}
	hc.hook.Store(&hook)

	resp, body := verDo(t, c, http.MethodGet, base+"/a", HeaderAccept, "application/json")
	assert.Equal(t, strconv.Itoa(o.get("/a")), body, "an invalidated entry must not be served (FromCache %v)", FromCache(resp))
}

func TestCacheABARecordEvictedDuringFetch(t *testing.T) {
	o := &verOrigin{ver: map[string]int{}}
	release, arrived := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/a" && r.Method == http.MethodGet && r.Header.Get("X-Hold") == "1":
			v := o.get("/a")

			close(arrived)
			<-release
			w.Header().Set(HeaderCacheControl, "max-age=1000")
			fmt.Fprint(w, v)
		case r.URL.Path == "/big":
			w.Header().Set(HeaderCacheControl, "max-age=1000")
			_, _ = w.Write(make([]byte, 900))
		default:
			o.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	mem := NewMemoryCache(0, WithMaxBytes(1500))
	c := &http.Client{Transport: NewCacheTransport(nil, mem, WithFreshness())}

	done := make(chan struct{})
	go func() {
		defer close(done)

		req, err := http.NewRequest(http.MethodGet, srv.URL+"/a", nil)
		if !assert.NoError(t, err) {
			return
		}

		req.Header.Set("X-Hold", "1")

		resp, err := c.Do(req)
		if !assert.NoError(t, err) {
			return
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	recvOrFail(t, arrived)
	verDo(t, c, http.MethodPost, srv.URL+"/a")
	verDo(t, c, http.MethodGet, srv.URL+"/x")
	verDo(t, c, http.MethodGet, srv.URL+"/big")
	verDo(t, c, http.MethodGet, srv.URL+"/big", HeaderAccept, "a/b")
	close(release)
	recvOrFail(t, done)
	resp, body := verDo(t, c, http.MethodGet, srv.URL+"/a", "X-Hold", "2")
	assert.Equal(t, strconv.Itoa(o.get("/a")), body, "fetched across the invalidation (FromCache %v)", FromCache(resp))
}

func TestCacheReloadWithFailedLookup(t *testing.T) {
	u := counterOrigin(t)
	fc := &flakyGet{Cache: NewMemoryCache(10)}
	rt := NewCacheTransport(nil, fc, WithFreshness()).(*cacheTransport)
	hc := &http.Client{Transport: rt}
	get := func(ctx context.Context) string {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		require.NoError(t, err)
		resp, err := hc.Do(req)
		require.NoError(t, err)

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		return string(b)
	}
	require.Equal(t, "v0", get(context.Background()))
	fc.fail.Store(true)
	require.Equal(t, "v1", get(withCacheReload(context.Background())))
	fc.fail.Store(false)
	rt.wg.Wait()
	assert.NotEqual(t, "v0", get(context.Background()), "the rejected entry must not survive the reload")
}

func TestCacheFailedLookupNeverServesOlder(t *testing.T) {
	u := counterOrigin(t)
	fc := &flakyGet{Cache: NewMemoryCache(10)}
	rt := NewCacheTransport(nil, fc, WithFreshness()).(*cacheTransport)
	hc := &http.Client{Transport: rt}
	_, body := verDo(t, hc, http.MethodGet, u)
	require.Equal(t, "v0", body)
	fc.fail.Store(true)

	_, body = verDo(t, hc, http.MethodGet, u)
	require.Equal(t, "v1", body)
	fc.fail.Store(false)
	rt.wg.Wait()

	_, body = verDo(t, hc, http.MethodGet, u)
	assert.NotEqual(t, "v0", body, "older than the v1 the caller already saw")
}

func TestCacheBackendCallsPerRequest(t *testing.T) {
	_, base := newVerOrigin(t)
	cc := &countingCache{Cache: NewMemoryCache(100)}
	rt := NewCacheTransport(nil, cc, WithFreshness()).(*cacheTransport)

	hc := &http.Client{Transport: rt}
	for _, tc := range []struct {
		name, method, path        string
		header                    []string
		gets, sets, adds, deletes int32
	}{
		{"miss", http.MethodGet, "/a", nil, 3, 1, 1, 0},
		{"hit", http.MethodGet, "/a", nil, 2, 0, 0, 0},
		{"Vary miss", http.MethodGet, "/va", nil, 4, 2, 1, 0},
		{"Vary hit", http.MethodGet, "/va", nil, 3, 0, 0, 0},
		{"unsafe, cached URL", http.MethodPost, "/a", nil, 1, 0, 0, 2},
		{"miss after the invalidation", http.MethodGet, "/a", nil, 3, 1, 1, 0},
		{"unsafe, uncached URL", http.MethodPut, "/u", nil, 1, 0, 0, 1},
		{"no-store response", http.MethodGet, "/nostore", nil, 2, 0, 1, 1},
		{"no-store request", http.MethodGet, "/n", []string{HeaderCacheControl, "no-store"}, 0, 0, 0, 0},
		{"HEAD, cached URL", http.MethodHead, "/a", nil, 2, 0, 0, 0},
	} {
		verDo(t, hc, tc.method, base+tc.path, tc.header...)
		rt.wg.Wait()
		assert.Equal(t, []int32{tc.gets, tc.sets, tc.adds, tc.deletes},
			[]int32{cc.gets.Swap(0), cc.sets.Swap(0), cc.adds.Swap(0), cc.dels.Swap(0)}, "%s: Gets, Sets, Adds, Deletes", tc.name)
	}
}

func TestCacheInvalidationOfUncachedURLsEvictsNothing(t *testing.T) {
	_, base := newVerOrigin(t)
	mem := NewMemoryCache(100)

	hc := &http.Client{Transport: NewCacheTransport(nil, mem, WithFreshness())}
	for i := range 40 {
		verDo(t, hc, http.MethodGet, fmt.Sprintf("%s/r%d", base, i))
	}

	for i := range 50 {
		verDo(t, hc, http.MethodPut, fmt.Sprintf("%s/upload/%d", base, i))
	}

	hits := 0

	for i := range 40 {
		if resp, _ := verDo(t, hc, http.MethodGet, fmt.Sprintf("%s/r%d", base, i)); FromCache(resp) {
			hits++
		}
	}

	assert.Equal(t, 40, hits)
	assert.Equal(t, 80, mem.Len(), "an entry and a record per cached URL")
}

func TestCacheInFlightGETNotStoredWhenRecordDeleteFails(t *testing.T) {
	o := &holdOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	cache := &failingDeleteCache{MemoryCache: NewMemoryCache(10)}
	c := fastClient(WithETagCache(cache, WithFreshness()))
	hold := o.holdNext("de")
	done := goGet(t, c, u, "de")
	recvOrFail(t, o.arrived)

	cache.deleteErr = errors.New("delete boom")

	featDo(t, c, http.MethodPut, u)

	cache.deleteErr = nil

	close(hold["de"])
	recvOrFail(t, done)

	resp, _ := featDo(t, c, http.MethodGet, u, "Accept-Language", "de")
	assert.False(t, FromCache(resp), "the response fetched across the PUT must not have been stored")
}

func TestCacheInvalidationInCoolOffPending(t *testing.T) {
	o := &featOrigin{}
	u := newFeatOrigin(t, o) + "/r"
	cache := &blockingDeleteCache{MemoryCache: NewMemoryCache(10), release: make(chan struct{})}
	rt := NewCacheTransport(nil, cache, WithFreshness()).(*cacheTransport)
	hc := &http.Client{Transport: rt}
	featDo(t, hc, http.MethodGet, u)
	rt.downUntil.Store(time.Now().Add(time.Hour).UnixNano())
	featDo(t, hc, http.MethodPut, u)
	rt.downUntil.Store(0)

	resp, _ := featDo(t, hc, http.MethodGet, u)
	assert.False(t, FromCache(resp), "the invalidated entry must not be served while its record's delete is pending")
	close(cache.release)
	rt.wg.Wait()
}

func TestCacheCoalescingAcrossAnotherProcessesInvalidation(t *testing.T) {
	var ver, gets atomic.Int32

	release, arrived := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			ver.Add(1)
			return
		}

		v := ver.Load()

		if gets.Add(1) == 1 {
			close(arrived)
			<-release
		}

		w.Header().Set(HeaderCacheControl, "max-age=1000")
		fmt.Fprint(w, v)
	}))
	t.Cleanup(srv.Close)

	shared := NewMemoryCache(100)
	a := &http.Client{Transport: NewCacheTransport(nil, shared, WithFreshness(), WithCoalescing())}
	b := &http.Client{Transport: NewCacheTransport(nil, shared, WithFreshness())}

	var wg sync.WaitGroup
	wg.Go(func() { verDo(t, a, http.MethodGet, srv.URL+"/a") })
	recvOrFail(t, arrived)
	verDo(t, b, http.MethodPost, srv.URL+"/a")
	wg.Go(func() { verDo(t, a, http.MethodGet, srv.URL+"/a") })

	for deadline := time.Now().Add(time.Second); gets.Load() < 2 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}

	close(release)
	wg.Wait()

	for _, c := range []*http.Client{a, b} {
		resp, body := verDo(t, c, http.MethodGet, srv.URL+"/a")
		assert.Equal(t, strconv.Itoa(int(ver.Load())), body, "a response from before the POST (FromCache %v)",
			FromCache(resp))
	}
}

func TestCacheLookupStartedWhileRecordDeletePending(t *testing.T) {
	o, base := newVerOrigin(t)
	u := base + "/r"
	cache := &pendingWindowCache{MemoryCache: NewMemoryCache(10), release: make(chan struct{})}
	rt := NewCacheTransport(nil, cache, WithFreshness()).(*cacheTransport)
	cache.rt = rt
	hc := &http.Client{Transport: rt}
	verDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	rt.downUntil.Store(time.Now().Add(time.Hour).UnixNano())
	verDo(t, hc, http.MethodPut, u)
	rt.downUntil.Store(0)
	cache.armed.Store(true)

	resp, body := verDo(t, hc, http.MethodGet, u, HeaderAccept, "application/json")
	assert.Equal(t, strconv.Itoa(o.get("/r")), body, "an invalidated entry (FromCache %v)", FromCache(resp))
	cache.once.Do(func() { close(cache.release) })
	rt.wg.Wait()
}

func TestCacheKeyFuncDroppingQueryHits(t *testing.T) {
	_, base := newVerOrigin(t)
	kf := func(r *http.Request) string {
		u := *r.URL
		q := u.Query()
		q.Del("sig")
		u.RawQuery = q.Encode()

		return r.Method + " " + u.String()
	}
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(100), WithFreshness(), WithCacheKeyFunc(kf))}
	hits := 0

	for i := range 10 {
		if resp, _ := verDo(t, hc, http.MethodGet, fmt.Sprintf("%s/obj?sig=%d", base, i)); FromCache(resp) {
			hits++
		}
	}

	assert.Equal(t, 9, hits)
}

func TestCacheInvalidationReachesOtherQueries(t *testing.T) {
	o, base := newVerOrigin(t)
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(100), WithFreshness())}
	verDo(t, hc, http.MethodGet, base+"/x?a")
	verDo(t, hc, http.MethodGet, base+"/x?b")
	resp, _ := verDo(t, hc, http.MethodGet, base+"/x?b")
	require.True(t, FromCache(resp))
	verDo(t, hc, http.MethodPost, base+"/x?a")
	resp, body := verDo(t, hc, http.MethodGet, base+"/x?b")
	assert.False(t, FromCache(resp))
	assert.Equal(t, strconv.Itoa(o.get("/x")), body)
}

func TestCacheRecordInAnotherFormatVersion(t *testing.T) {
	_, base := newVerOrigin(t)
	d, err := NewDiskCache(t.TempDir(), 0)
	require.NoError(t, err)
	key := urlGenerationKey(getReq(t, base+"/r"))
	data, err := EncodeCachedResponse(key, &CachedResponse{Generation: "old"})
	require.NoError(t, err)

	data[len(codecMagic)-1]++
	p := d.path(hashCacheKey(key))
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
	require.NoError(t, os.WriteFile(p, data, 0o600))

	hc := &http.Client{Transport: NewCacheTransport(nil, d, WithFreshness())}
	hits := 0

	for range 5 {
		if resp, _ := verDo(t, hc, http.MethodGet, base+"/r"); FromCache(resp) {
			hits++
		}
	}

	assert.Equal(t, 4, hits)
}

func TestCacheUnrelatedInvalidationsRarelyLoseStores(t *testing.T) {
	release := make(chan struct{})

	var (
		released atomic.Bool
		inflight sync.WaitGroup
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && !released.Load() {
			inflight.Done()
			<-release
		}

		w.Header().Set(HeaderCacheControl, "max-age=1000")
		_, _ = io.WriteString(w, "x")
	}))
	t.Cleanup(srv.Close)

	tr := &http.Transport{MaxIdleConnsPerHost: 128}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: NewCacheTransport(tr, NewMemoryCache(0), WithFreshness())}

	const gets, posts = 100, 100

	var wg sync.WaitGroup

	inflight.Add(gets)

	for i := range gets {
		wg.Go(func() {
			resp, err := hc.Get(fmt.Sprintf("%s/g%d", srv.URL, i))
			if err != nil {
				t.Errorf("GET /g%d: %v", i, err)
				return
			}

			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		})
	}

	arrived := make(chan struct{})

	go func() { inflight.Wait(); close(arrived) }()

	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		released.Store(true)
		close(release)
		t.Fatal("not every GET reached the origin")
	}

	for i := range posts {
		verDo(t, hc, http.MethodPost, fmt.Sprintf("%s/p%d", srv.URL, i))
	}

	released.Store(true)
	close(release)
	wg.Wait()

	stored := 0

	for i := range gets {
		if resp, _ := verDo(t, hc, http.MethodGet, fmt.Sprintf("%s/g%d", srv.URL, i)); FromCache(resp) {
			stored++
		}
	}

	assert.GreaterOrEqual(t, stored, gets*9/10, "stored %d of %d", stored, gets)
}

func TestCacheInvalidationEmptyPathIsRoot(t *testing.T) {
	var ver atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			ver.Add(1)
			return
		}

		w.Header().Set(HeaderCacheControl, "max-age=1000")
		fmt.Fprintf(w, "v%d", ver.Load())
	}))
	t.Cleanup(srv.Close)

	for _, tc := range []struct{ get, post string }{{"", "/"}, {"/", ""}} {
		t.Run(fmt.Sprintf("GET %q POST %q", tc.get, tc.post), func(t *testing.T) {
			hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(0), WithFreshness())}
			_, before := verDo(t, hc, http.MethodGet, srv.URL+tc.get)
			resp, _ := verDo(t, hc, http.MethodGet, srv.URL+tc.get)
			require.True(t, FromCache(resp), "second GET is a hit")
			verDo(t, hc, http.MethodPost, srv.URL+tc.post)
			resp, after := verDo(t, hc, http.MethodGet, srv.URL+tc.get)
			assert.False(t, FromCache(resp), "GET after the POST must not be a hit")
			assert.NotEqual(t, before, after)
		})
	}
}

type verOrigin struct {
	mu  sync.Mutex
	ver map[string]int
}

func newVerOrigin(t *testing.T) (*verOrigin, string) {
	t.Helper()

	o := &verOrigin{ver: map[string]int{}}
	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)

	return o, srv.URL
}

func (o *verOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		o.ver[r.URL.Path]++
		fmt.Fprint(w, o.ver[r.URL.Path])

		return
	}

	v := o.ver[r.URL.Path]

	w.Header().Set(HeaderCacheControl, "max-age=100000")
	w.Header().Set(HeaderETag, fmt.Sprintf(`"v%d"`, v))

	if strings.HasPrefix(r.URL.Path, "/v") {
		w.Header().Set(HeaderVary, "Accept-Language")
	}

	if r.URL.Path == "/nostore" {
		w.Header().Set(HeaderCacheControl, "no-store")
	}

	fmt.Fprint(w, v)
}

func (o *verOrigin) get(p string) int {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.ver[p]
}

func verDo(t *testing.T, hc *http.Client, method, u string, h ...string) (*http.Response, string) {
	t.Helper()

	req, err := http.NewRequest(method, u, nil)
	require.NoError(t, err)

	for i := 0; i+1 < len(h); i += 2 {
		req.Header.Set(h[i], h[i+1])
	}

	resp, err := hc.Do(req)
	require.NoError(t, err)
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()

	return resp, string(b)
}

func runSoundness(t *testing.T, cache Cache, reopen func() Cache, seed int64, steps int) {
	t.Helper()
	o, base := newVerOrigin(t)
	hc := &http.Client{Transport: NewCacheTransport(nil, cache, WithFreshness())}

	rng := rand.New(rand.NewSource(seed))
	for i := range steps {
		p := soundnessPaths[rng.Intn(len(soundnessPaths))]
		h := soundnessHeaders[rng.Intn(len(soundnessHeaders))]
		method := http.MethodGet

		switch op := rng.Intn(10); {
		case op == 0:
			method = http.MethodPost
		case op == 1:
			method = http.MethodHead
		case op == 2 && reopen != nil && rng.Intn(5) == 0:
			hc = &http.Client{Transport: NewCacheTransport(nil, reopen(), WithFreshness())}
			continue
		}

		resp, body := verDo(t, hc, method, base+p, h...)
		switch method {
		case http.MethodGet:
			require.Equal(t, strconv.Itoa(o.get(p)), body, "seed %d step %d: GET %s %v (FromCache %v)", seed, i, p, h,
				FromCache(resp))
		case http.MethodHead:
			require.Equal(t, fmt.Sprintf(`"v%d"`, o.get(p)), resp.Header.Get(HeaderETag),
				"seed %d step %d: HEAD %s %v (FromCache %v)", seed, i, p, h, FromCache(resp))
		}
	}
}

type randomEvict struct {
	*MemoryCache
	rng *rand.Rand
	n   int
}

func (c *randomEvict) Set(ctx context.Context, k string, r *CachedResponse) error {
	err := c.MemoryCache.Set(ctx, k, r)
	c.mu.Lock()

	keys := make([]string, 0, len(c.items))
	for key := range c.items {
		keys = append(keys, key)
	}
	c.mu.Unlock()

	if len(keys) > c.n {
		slices.Sort(keys)
		_ = c.Delete(ctx, keys[c.rng.Intn(len(keys))])
	}

	return err
}

func (c *randomEvict) Add(ctx context.Context, k string, r *CachedResponse) (bool, error) {
	if _, ok, _ := c.Get(ctx, k); ok {
		return false, nil
	}

	return true, c.Set(ctx, k, r)
}

type hookCache struct {
	Cache
	hook atomic.Pointer[func(key string)]
}

func (c *hookCache) Get(ctx context.Context, k string) (*CachedResponse, bool, error) {
	r, ok, err := c.Cache.Get(ctx, k)
	if h := c.hook.Load(); h != nil {
		(*h)(k)
	}

	return r, ok, err
}

type flakyGet struct {
	Cache
	fail atomic.Bool
}

func (c *flakyGet) Get(ctx context.Context, k string) (*CachedResponse, bool, error) {
	if c.fail.Load() {
		return nil, false, errors.New("transient")
	}

	return c.Cache.Get(ctx, k)
}

func counterOrigin(t *testing.T) string {
	t.Helper()

	var n atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(HeaderCacheControl, "max-age=1000")
		fmt.Fprintf(w, "v%d", n.Add(1)-1)
	}))
	t.Cleanup(srv.Close)

	return srv.URL + "/a"
}

type countingCache struct {
	Cache
	gets, sets, adds, dels atomic.Int32
}

func (c *countingCache) Get(ctx context.Context, k string) (*CachedResponse, bool, error) {
	c.gets.Add(1)
	return c.Cache.Get(ctx, k)
}

func (c *countingCache) Set(ctx context.Context, k string, r *CachedResponse) error {
	c.sets.Add(1)
	return c.Cache.Set(ctx, k, r)
}

func (c *countingCache) Delete(ctx context.Context, k string) error {
	c.dels.Add(1)
	return c.Cache.Delete(ctx, k)
}

func (c *countingCache) Add(ctx context.Context, k string, r *CachedResponse) (bool, error) {
	c.adds.Add(1)
	return c.Cache.(CacheAdder).Add(ctx, k, r)
}

type blockingDeleteCache struct {
	*MemoryCache
	release chan struct{}
}

func (c *blockingDeleteCache) Delete(ctx context.Context, key string) error {
	<-c.release
	return c.MemoryCache.Delete(ctx, key)
}

type addingRedis struct {
	*fakeRedis
}

func (f *addingRedis) SetNX(_ context.Context, key string, v []byte, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return false, f.err
	}

	if _, ok := f.data[key]; ok {
		return false, nil
	}

	f.data[key] = slices.Clone(v)
	f.ttls[key] = ttl

	return true, nil
}

type pendingWindowCache struct {
	*MemoryCache
	release chan struct{}
	once    sync.Once
	armed   atomic.Bool
	rt      *cacheTransport
}

func (c *pendingWindowCache) Delete(ctx context.Context, key string) error {
	<-c.release
	return c.MemoryCache.Delete(ctx, key)
}

func (c *pendingWindowCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	r, ok, err := c.MemoryCache.Get(ctx, key)
	if c.armed.Load() && strings.HasPrefix(key, urlGenerationKeyPrefix) {
		c.once.Do(func() { close(c.release) })

		for deadline := time.Now().Add(2 * time.Second); c.pendingDeletes() && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
	}

	return r, ok, err
}

func (c *pendingWindowCache) pendingDeletes() bool {
	for i := range c.rt.pending {
		if c.rt.pending[i].Load() > 0 {
			return true
		}
	}

	return false
}
