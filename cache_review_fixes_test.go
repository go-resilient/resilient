package resilient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheStoresBodyClosedAtContentLengthWithoutEOF(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=300")
		w.Header().Set("ETag", `"a"`)
		_, _ = io.WriteString(w, `{"a":"1"}`)
	}))
	srv.EnableHTTP2 = true

	srv.StartTLS()
	defer srv.Close()

	mem := NewMemoryCache(10)

	hc := &http.Client{Transport: NewCacheTransport(srv.Client().Transport, mem, WithFreshness())}
	for i := range 3 {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		if i == 0 && resp.ProtoMajor != 2 {
			t.Fatalf("proto %s, want HTTP/2", resp.Proto)
		}

		var v map[string]string
		if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
			t.Fatal(err)
		}

		resp.Body.Close()
	}

	if got := hits.Load(); got != 1 {
		t.Fatalf("origin hits = %d, want 1 (entries %d)", got, entryCount(mem))
	}
}

func TestCacheBackendTimeoutFailsOpen(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"a"`)
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	t.Run("get", func(t *testing.T) {
		c := New(WithETagCache(&hangingCache{MemoryCache: NewMemoryCache(1), hangGet: true}, WithCacheBackendTimeout(50*time.Millisecond)))
		c.AttemptTimeout = 5 * time.Second
		start := time.Now()

		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("hanging Get failed the request: %v", err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if d := time.Since(start); d > time.Second {
			t.Fatalf("took %v", d)
		}
	})
	t.Run("set default", func(t *testing.T) {
		hc := &http.Client{Transport: NewCacheTransport(nil, &hangingCache{MemoryCache: NewMemoryCache(1), hangSet: true})}
		start := time.Now()

		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		if b, err := io.ReadAll(resp.Body); err != nil || string(b) != "hello" {
			t.Fatalf("read %q, %v", b, err)
		}

		resp.Body.Close()

		if d := time.Since(start); d < 900*time.Millisecond || d > 2*time.Second {
			t.Fatalf("read with a hanging Set took %v, want about the 1s default", d)
		}
	})
	t.Run("delete", func(t *testing.T) {
		cookieSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{Name: "s", Value: "1"})
			w.Header().Set("ETag", `"b"`)
			_, _ = io.WriteString(w, "fresh")
		}))
		defer cookieSrv.Close()

		cache := &hangingCache{MemoryCache: NewMemoryCache(1), hangDelete: true}
		req, _ := http.NewRequest(http.MethodGet, cookieSrv.URL, nil)
		_ = cache.MemoryCache.Set(context.Background(), DefaultCacheKey(req), &CachedResponse{StatusCode: 200, ETag: `"a"`, Header: http.Header{}})
		hc := &http.Client{Transport: NewCacheTransport(nil, cache, WithCacheBackendTimeout(50*time.Millisecond))}
		start := time.Now()

		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if d := time.Since(start); d > time.Second {
			t.Fatalf("took %v", d)
		}
	})
}

func TestCacheRevalidationErrorStatusRemovesEntry(t *testing.T) {
	for _, code := range []int{http.StatusNotFound, http.StatusGone, http.StatusForbidden, http.StatusMovedPermanently} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var gone atomic.Bool

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if gone.Load() {
					if code == http.StatusMovedPermanently {
						w.Header().Set("Location", "/elsewhere")
					}

					w.WriteHeader(code)

					return
				}

				w.Header().Set("Cache-Control", "max-age=0")
				w.Header().Set("ETag", `"a"`)
				_, _ = io.WriteString(w, "secret")
			}))
			defer srv.Close()

			mem := NewMemoryCache(10)
			rt := NewCacheTransport(nil, mem, WithStaleWhileRevalidate(time.Hour), WithStaleIfError(time.Hour))
			get := func() *http.Response {
				req, _ := http.NewRequest(http.MethodGet, srv.URL+"/x", nil)

				resp, err := rt.RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}

				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()

				return resp
			}
			get()
			gone.Store(true)

			if r := get(); r.Header.Get("X-Cache") != "STALE" {
				t.Fatalf("X-Cache %q, want STALE", r.Header.Get("X-Cache"))
			}

			rt.(*cacheTransport).wg.Wait()

			if r := get(); r.StatusCode != code {
				t.Fatalf("after the background revalidation got %d (X-Cache %q), want %d", r.StatusCode, r.Header.Get("X-Cache"), code)
			}
		})
	}
}

func TestCacheRevalidation5xxKeepsEntry(t *testing.T) {
	var fail atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("ETag", `"a"`)
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	rt := NewCacheTransport(nil, NewMemoryCache(10), WithStaleIfError(time.Hour))

	hc := &http.Client{Transport: rt}
	for i := range 3 {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if string(b) != "ok" {
			t.Fatalf("request %d: %q", i, b)
		}

		fail.Store(true)
	}
}

// C4: a retry after a response the client judged bad goes to the origin, not to the entry that response left behind.
//
//nolint:gocyclo
func TestCacheRetryAfterRejectedResponseBypassesEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		freshness bool
		viaCheck  bool
	}{
		{"handler, fresh entry", true, false},
		{"handler, revalidated entry", false, false},
		{"CheckRetry, fresh entry", true, true},
		{"CheckRetry, revalidated entry", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits, conditional atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := hits.Add(1)

				w.Header().Set("Cache-Control", "max-age=60")
				w.Header().Set("ETag", `"a"`)

				if r.Header.Get("If-None-Match") == `"a"` {
					conditional.Add(1)
					w.WriteHeader(http.StatusNotModified)

					return
				}

				if n == 1 {
					_, _ = io.WriteString(w, `{"status":"garbage`)
					return
				}

				_, _ = io.WriteString(w, `{"status":"ok"}`)
			}))
			defer srv.Close()

			var opts []CacheOption
			if tc.freshness {
				opts = append(opts, WithFreshness())
			}

			c := New(WithETagCache(NewMemoryCache(10), opts...), WithRetryWait(time.Millisecond, time.Millisecond))
			valid := func(b []byte) error {
				var v map[string]string
				return json.Unmarshal(b, &v)
			}

			if tc.viaCheck {
				c.CheckRetry = func(ctx context.Context, resp *http.Response, err error) (bool, error) {
					if err == nil && resp.StatusCode == http.StatusOK {
						b, _ := io.ReadAll(resp.Body)
						resp.Body = io.NopCloser(bytes.NewReader(b))

						return valid(b) != nil, nil
					}

					return DefaultRetryPolicy(ctx, resp, err)
				}
			}

			do := func() string {
				req, _ := NewRequest(http.MethodGet, srv.URL, nil)
				if !tc.viaCheck {
					req.SetResponseHandler(func(resp *http.Response) error {
						b, _ := io.ReadAll(resp.Body)
						return valid(b)
					})
				}

				resp, err := c.DoRequest(req)
				if err != nil {
					t.Fatalf("Do: %v (origin hits %d)", err, hits.Load())
				}

				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()

				return string(b)
			}
			do()

			if got := hits.Load(); got != 2 {
				t.Fatalf("origin hits = %d, want 2 (conditional %d)", got, conditional.Load())
			}

			if got := conditional.Load(); got != 0 {
				t.Fatalf("the retry revalidated the rejected entry")
			}

			if !tc.viaCheck {
				do()
			} else if b := do(); b != `{"status":"ok"}` {
				t.Fatalf("later request got %q", b)
			}

			if tc.freshness && hits.Load() != 2 {
				t.Fatalf("the good response was not stored: origin hits %d", hits.Load())
			}
		})
	}
}

func TestCacheUpstreamXCacheIsNotTrusted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Cache", "HIT")
		w.Header().Set("ETag", `"a"`)

		if r.Header.Get("If-None-Match") == `"a"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10))}
	for i, want := range []bool{false, true} {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if FromCache(resp) != want || IsStale(resp) {
			t.Fatalf("request %d: FromCache %v, IsStale %v (X-Cache %q), want FromCache %v", i, FromCache(resp), IsStale(resp), resp.Header.Values("X-Cache"), want)
		}
	}

	req, _ := http.NewRequest(http.MethodOptions, srv.URL, nil)

	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}

	resp.Body.Close()

	if FromCache(resp) {
		t.Fatal("OPTIONS: FromCache")
	}
}

func TestAttemptTimeoutIgnoresUpstreamXCache(t *testing.T) {
	c := New(WithRetryMax(0), WithHTTPClient(&http.Client{Transport: RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()

		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"X-Cache": {"HIT"}},
			Body:       io.NopCloser(bytes.NewReader([]byte("x"))),
			Request:    req,
		}, nil
	})}))
	c.AttemptTimeout = 20 * time.Millisecond

	resp, err := c.Get("http://example.test/")
	if resp != nil {
		resp.Body.Close()
	}

	if !errors.Is(err, ErrAttemptTimeout) {
		t.Fatalf("err = %v (resp %v), want ErrAttemptTimeout", err, resp != nil)
	}
}

func TestHeaderRateLimiterUpdateIgnoresUpstreamXCacheInDo(t *testing.T) {
	resp := rateLimited(http.StatusOK, "RateLimit-Remaining", "100", "RateLimit-Reset", "60")
	resp.Header.Set("X-Cache", "HIT")

	req := getReq(t, hostA)
	l, clk, _ := newTestLimiter(WithMaxWait(0))
	reportTo(l, hostA, 100, time.Minute)

	if err := l.Wait(context.Background(), req); err != nil {
		t.Fatal(err)
	}

	clk.advance(time.Second)
	l.Update(req.WithContext(withAttemptReport(req.Context(), &attemptReport{})), resp)
	wantLimiterState(t, l, hostA, []int64{100}, 0)
}

func TestCoalescingTransportPanicReachesEveryCaller(t *testing.T) {
	release := make(chan struct{})

	var sent atomic.Int32

	rt := NewCacheTransport(RoundTripFunc(func(*http.Request) (*http.Response, error) {
		sent.Add(1)
		<-release
		panic("boom")
	}), NewMemoryCache(1), WithCoalescing())
	co := rt.(*cacheTransport).next.(*coalescer)

	const callers = 3

	recovered := make(chan any, callers)
	for range callers {
		go func() {
			defer func() { recovered <- recover() }()

			req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
			_, _ = rt.RoundTrip(req)
		}()
	}

	waitFor(t, func() bool {
		co.mu.Lock()
		defer co.mu.Unlock()

		for _, call := range co.calls {
			return len(call.parts) == callers
		}

		return false
	})
	close(release)

	for range callers {
		v := <-recovered
		if v == nil {
			t.Fatal("a caller returned without the panic")
		}

		if !strings.Contains(fmt.Sprint(v), "boom") {
			t.Fatalf("panic value %v doesn't carry the original", v)
		}
	}

	if n := sent.Load(); n != 1 {
		t.Fatalf("%d requests sent, want 1", n)
	}

	co.mu.Lock()
	defer co.mu.Unlock()

	if len(co.calls) != 0 {
		t.Fatalf("%d calls left behind", len(co.calls))
	}
}

func TestCoalescingBodyPanicIsAnError(t *testing.T) {
	rt := NewCacheTransport(RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, ContentLength: 10, Body: panickingBody{}, Request: req}, nil
	}), NewMemoryCache(1), WithCoalescing())
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if _, err := io.ReadAll(resp.Body); err == nil || !strings.Contains(err.Error(), "body boom") {
		t.Fatalf("read error %v, want the panic", err)
	}
}

func TestCodecRejectsTruncatedAndCorruptedEntries(t *testing.T) {
	e := &CachedResponse{StatusCode: 200, Header: http.Header{"Content-Length": {"10"}}, Body: []byte("0123456789"), StoredAt: time.Now()}

	data, err := EncodeCachedResponse("k", e)
	if err != nil {
		t.Fatal(err)
	}

	for cut := 1; cut <= len(e.Body)+1; cut++ {
		if got, err := DecodeCachedResponse("k", data[:len(data)-cut]); !errors.Is(err, ErrCorruptCacheEntry) {
			t.Fatalf("truncated by %d: err %v, body %q", cut, err, got.Body)
		}
	}

	flipped := bytes.Clone(data)

	flipped[len(flipped)-1] ^= 0xff
	if _, err := DecodeCachedResponse("k", flipped); !errors.Is(err, ErrCorruptCacheEntry) {
		t.Fatalf("flipped body byte: err %v", err)
	}

	if _, err := DecodeCachedResponse("k", append(bytes.Clone(data), 'x')); !errors.Is(err, ErrCorruptCacheEntry) {
		t.Fatalf("extra byte: err %v", err)
	}

	d, err := NewDiskCache(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := d.Set(ctx, "k", e); err != nil {
		t.Fatal(err)
	}

	path := d.path(hashCacheKey("k"))
	if err := os.Truncate(path, int64(len(data)-6)); err != nil {
		t.Fatal(err)
	}

	if got, ok, err := d.Get(ctx, "k"); ok || err != nil {
		t.Fatalf("crash-truncated disk entry: ok %v, err %v, body %q", ok, err, got.Body)
	}
}

func TestDiskCacheEvictionDoesNotRemoveRewrittenEntry(t *testing.T) {
	ctx := context.Background()
	lost := 0

	for range 300 {
		d, err := NewDiskCache(t.TempDir(), 3000)
		if err != nil {
			t.Fatal(err)
		}

		_ = d.Set(ctx, "a", &CachedResponse{StatusCode: 200, Body: make([]byte, 1000)})
		_ = d.Set(ctx, "b", &CachedResponse{StatusCode: 200, Body: make([]byte, 1000)})

		var wg sync.WaitGroup
		wg.Go(func() { _ = d.Set(ctx, "c", &CachedResponse{StatusCode: 200, Body: make([]byte, 1500)}) })
		wg.Go(func() { _ = d.Set(ctx, "a", &CachedResponse{StatusCode: 200, Body: make([]byte, 10)}) })
		wg.Wait()
		d.mu.Lock()
		_, indexed := d.items[hashCacheKey("a")]
		d.mu.Unlock()

		if _, err := os.Stat(d.path(hashCacheKey("a"))); indexed && err != nil {
			lost++
		}
	}

	if lost > 0 {
		t.Fatalf("%d of 300 rounds left an indexed entry without its file", lost)
	}
}

// RFC 9111 §4.2.1 and §1.2.2: an invalid max-age makes the response stale (Expires is not consulted), an overflowing
// one saturates at 2^31 seconds, and of duplicates the first counts.
func TestFreshnessLifetimeMaxAgeEdgeCases(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		cc   []string
		want time.Duration
	}{
		{[]string{"max-age=-1"}, 0},
		{[]string{"max-age=abc"}, 0},
		{[]string{"max-age="}, 0},
		{[]string{"max-age"}, 0},
		{[]string{"max-age=99999999999999999999"}, (1 << 31) * time.Second},
		{[]string{"max-age=0, max-age=3600"}, 0},
		{[]string{"max-age=60, max-age=0"}, time.Minute},
		{[]string{"max-age=60", "max-age=0"}, time.Minute},
		{[]string{`max-age="60"`}, time.Minute},
	} {
		e := &CachedResponse{Header: http.Header{
			"Cache-Control": tc.cc,
			"Expires":       {now.Add(time.Hour).UTC().Format(http.TimeFormat)},
			"Date":          {now.UTC().Format(http.TimeFormat)},
		}, StoredAt: now}
		if got := freshnessLifetime(e); got != tc.want {
			t.Errorf("%q: lifetime %v, want %v", tc.cc, got, tc.want)
		}
	}

	e := &CachedResponse{Header: http.Header{"Age": {"99999999999999999999"}, "Cache-Control": {"max-age=3600"}}, StoredAt: now}
	if f := evaluate(e, cacheControl{}, now, heuristic{}); f.fresh {
		t.Errorf("an overflowing Age is fresh (age %v)", f.age)
	}
}

// RFC 9111 §3.2: a 304 updates every stored header field but the ones that describe the stored body, belong to one
// exchange or one connection, or are this cache's own.
func TestCache304UpdatesStoredHeaders(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)

		w.Header().Set("ETag", `"a"`)
		w.Header().Set("X-Version", fmt.Sprint(n))
		w.Header().Set("Link", fmt.Sprintf("</p%d>; rel=next", n))

		if r.Header.Get("If-None-Match") != "" {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Range", "bytes 0-0/1")
			w.Header().Set("X-Cache", "HIT from upstream")
			w.Header().Set("Connection", "X-Hop")
			w.Header().Set("X-Hop", "1")
			w.Header().Set("Set-Cookie", "s=1")
			w.WriteHeader(http.StatusNotModified)

			return
		}

		_, _ = io.WriteString(w, "x")
	}))
	defer srv.Close()

	mem := NewMemoryCache(10)
	hc := &http.Client{Transport: NewCacheTransport(&http.Transport{DisableCompression: true}, mem)}
	get := func() *http.Response {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		if b, _ := io.ReadAll(resp.Body); string(b) != "x" {
			t.Fatalf("body %q", b)
		}

		resp.Body.Close()

		return resp
	}
	get()

	for i, want := range []string{"2", "3"} {
		r := get()
		if got := r.Header.Get("X-Version"); got != want {
			t.Fatalf("after 304 #%d: X-Version %q, want %q", i+1, got, want)
		}

		if got := r.Header.Get("Link"); got != "</p"+want+">; rel=next" {
			t.Fatalf("after 304 #%d: Link %q", i+1, got)
		}

		if got := r.Header.Values("X-Cache"); len(got) != 1 || got[0] != "HIT" {
			t.Fatalf("X-Cache %q", got)
		}

		if r.Header.Get("Content-Range") != "" || r.Header.Get("X-Hop") != "" || r.Header.Get("Content-Length") != "1" {
			t.Fatalf("merged a field it must not: %v", r.Header)
		}
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)

	stored, _, _ := mem.Get(context.Background(), DefaultCacheKey(req))
	for _, name := range []string{"Set-Cookie", "X-Cache", "X-Hop", "Content-Range", "Connection"} {
		if v := stored.Header.Values(name); len(v) > 0 {
			t.Errorf("stored %s: %q", name, v)
		}
	}

	if stored.Header.Get("X-Version") != "3" {
		t.Errorf("stored X-Version %q", stored.Header.Get("X-Version"))
	}
}

func TestCache304KeepsDecodedBodyConsistent(t *testing.T) {
	entry := &CachedResponse{StatusCode: 200, ETag: `"a"`, Header: http.Header{"Etag": {`"a"`}}, Body: []byte("x"), Uncompressed: true}
	notModified := &http.Response{StatusCode: http.StatusNotModified, Header: http.Header{"Content-Encoding": {"gzip"}, "Content-Length": {"20"}, "X-New": {"1"}}, Body: http.NoBody}
	tr := NewCacheTransport(RoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, nil }), NewMemoryCache(1)).(*cacheTransport)
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	resp := tr.refresh(context.Background(), req, DefaultCacheKey(req), DefaultCacheKey(req), entry, notModified, nil, time.Now(), urlGen{read: true})
	if resp.Header.Get("Content-Encoding") != "" || resp.Header.Get("Content-Length") != "1" || resp.Header.Get("X-New") != "1" {
		t.Fatalf("header %v", resp.Header)
	}
}

func TestCacheHonoursRequestMinFresh(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Cache-Control", "max-age=60")
		_, _ = io.WriteString(w, "x")
	}))
	defer srv.Close()

	for _, swr := range []bool{false, true} {
		hits.Store(0)

		opts := []CacheOption{WithFreshness()}
		if swr {
			opts = append(opts, WithStaleWhileRevalidate(time.Hour))
		}

		rt := NewCacheTransport(nil, NewMemoryCache(10), opts...)
		get := func(cc string) string {
			req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
			if cc != "" {
				req.Header.Set("Cache-Control", cc)
			}

			resp, err := rt.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}

			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()

			return resp.Header.Get("X-Cache")
		}
		get("")

		if x := get("min-fresh=30"); x != "HIT" {
			t.Fatalf("swr %v: min-fresh=30 of 60s left: X-Cache %q, want HIT", swr, x)
		}

		if x := get("min-fresh=120"); x != "" {
			t.Fatalf("swr %v: min-fresh=120 of 60s left: X-Cache %q, want a network response", swr, x)
		}

		if n := hits.Load(); n != 2 {
			t.Fatalf("swr %v: origin hits %d, want 2", swr, n)
		}

		rt.(*cacheTransport).wg.Wait()
	}
}

func TestDefaultCacheKeyHoldsURLCredentials(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://user:pa55@example.test/p?api_key=s3cret#frag", nil)
	req.Header.Set("Authorization", "Bearer t0ken")

	key := DefaultCacheKey(req)
	if strings.Contains(key, "t0ken") || strings.Contains(key, "frag") {
		t.Fatalf("key %q holds a header value or the fragment", key)
	}

	for _, s := range []string{"pa55", "api_key=s3cret"} {
		if !strings.Contains(key, s) {
			t.Fatalf("key %q lacks %q: update DefaultCacheKey's doc", key, s)
		}
	}
}

func TestCache304KeepsVaryMarker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"a"`)
		w.Header().Set("Vary", "Accept-Language")

		if r.Header.Get("If-None-Match") == `"a"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "x")
	}))
	defer srv.Close()

	cache := &setCountingCache{MemoryCache: NewMemoryCache(10), sets: map[string]int{}}
	hc := &http.Client{Transport: NewCacheTransport(nil, cache)}

	var resp *http.Response

	for range 3 {
		req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
		req.Header.Set("Accept-Language", "en")

		var err error
		if resp, err = hc.Do(req); err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}

	if !FromCache(resp) {
		t.Fatal("not revalidated")
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()

	if len(cache.sets) != 2 {
		t.Fatalf("sets %v, want a marker and a variant", cache.sets)
	}

	for key, n := range cache.sets {
		marker := !strings.Contains(key, " vary:")
		if want := map[bool]int{true: 1, false: 3}[marker]; n != want {
			t.Errorf("%q written %d times, want %d (marker %v)", key, n, want, marker)
		}
	}
}

func TestCacheTeeBodyCloseDuringRead(t *testing.T) {
	sets := &setCountingCache{MemoryCache: NewMemoryCache(10), sets: map[string]int{}}
	rt := NewCacheTransport(RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, ProtoMajor: 2, Header: http.Header{"Etag": {`"a"`}}, ContentLength: 5,
			Body: &blockingBody{unblock: make(chan struct{})}, Request: r}, nil
	}), sets)
	req, _ := http.NewRequest(http.MethodGet, "http://x.invalid/", nil)

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)

		_, _ = io.ReadAll(resp.Body)
	}()

	time.Sleep(20 * time.Millisecond)
	resp.Body.Close()
	<-done
	sets.mu.Lock()
	defer sets.mu.Unlock()

	for key, n := range sets.sets {
		if n > 1 {
			t.Fatalf("%s stored %d times, want at most once", key, n)
		}
	}
}

func TestCacheTeeBodyNotStoredAfterReadError(t *testing.T) {
	mem := NewMemoryCache(10)
	rt := NewCacheTransport(RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, ProtoMajor: 2, Header: http.Header{"Etag": {`"a"`}}, ContentLength: 5,
			Body: &failingAfterBody{data: []byte("hello")}, Request: r}, nil
	}), mem)
	req, _ := http.NewRequest(http.MethodGet, "http://x.invalid/", nil)

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := io.ReadAll(resp.Body); err == nil {
		t.Fatal("want the read error")
	}

	resp.Body.Close()

	if n := entryCount(mem); n != 0 {
		t.Fatalf("%d entries stored after a failed read", n)
	}
}

func TestCacheStatusesAboutTheRequestKeepEntry(t *testing.T) {
	for _, code := range []int{http.StatusRequestedRangeNotSatisfiable, http.StatusProxyAuthRequired, http.StatusMisdirectedRequest, http.StatusTooEarly, http.StatusBadRequest} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var fail atomic.Bool

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if fail.Load() {
					w.WriteHeader(code)
					return
				}

				w.Header().Set("ETag", `"a"`)
				w.Header().Set("Cache-Control", "max-age=300")
				_, _ = io.WriteString(w, "0123456789")
			}))
			defer srv.Close()

			mem := NewMemoryCache(10)
			hc := &http.Client{Transport: NewCacheTransport(nil, mem, WithFreshness())}
			get := func(name, value string) *http.Response {
				req, _ := http.NewRequest(http.MethodGet, srv.URL+"/x", nil)
				if name != "" {
					req.Header.Set(name, value)
				}

				resp, err := hc.Do(req)
				if err != nil {
					t.Fatal(err)
				}

				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()

				return resp
			}
			get("", "")
			fail.Store(true)

			var r *http.Response
			if code == http.StatusRequestedRangeNotSatisfiable {
				r = get("Range", "bytes=100-200")
			} else {
				r = get("Cache-Control", "no-cache")
			}

			if r.StatusCode != code {
				t.Fatalf("status %d, want %d", r.StatusCode, code)
			}

			if r := get("", ""); r.Header.Get("X-Cache") != "HIT" {
				t.Fatalf("entry removed by a %d (X-Cache %q, status %d)", code, r.Header.Get("X-Cache"), r.StatusCode)
			}
		})
	}
}

func TestCacheRangeRequestNeverRemovesEntry(t *testing.T) {
	var fail atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		w.Header().Set("ETag", `"a"`)
		w.Header().Set("Cache-Control", "max-age=300")
		_, _ = io.WriteString(w, "0123456789")
	}))
	defer srv.Close()

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithFreshness())}
	get := func(kv ...string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/x", nil)
		for i := 0; i+1 < len(kv); i += 2 {
			req.Header.Set(kv[i], kv[i+1])
		}

		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		return resp
	}
	get()
	fail.Store(true)

	if r := get("Range", "bytes=2-4", "Cache-Control", "no-cache"); r.StatusCode != http.StatusNotFound {
		t.Fatalf("status %d", r.StatusCode)
	}

	if r := get(); r.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("entry removed by a ranged 404 (X-Cache %q)", r.Header.Get("X-Cache"))
	}
}

func TestCache304NeverTakesContentEncoding(t *testing.T) {
	tr := NewCacheTransport(RoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, nil }), NewMemoryCache(1)).(*cacheTransport)
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	for _, stored := range []string{"", "gzip"} {
		header := http.Header{"Etag": {`"a"`}}
		if stored != "" {
			header.Set("Content-Encoding", stored)
		}

		entry := &CachedResponse{StatusCode: 200, ETag: `"a"`, Header: header, Body: []byte("x")}
		notModified := &http.Response{StatusCode: http.StatusNotModified, Header: http.Header{"Content-Encoding": {"br"}}, Body: http.NoBody}

		resp := tr.refresh(context.Background(), req, DefaultCacheKey(req), DefaultCacheKey(req), entry, notModified, nil, time.Now(), urlGen{read: true})
		if got := resp.Header.Get("Content-Encoding"); got != stored {
			t.Fatalf("stored Content-Encoding %q, after a 304 with br: %q", stored, got)
		}
	}
}

func TestCacheRejectedEntryRemovedWhenRetriesFail(t *testing.T) {
	for _, coalesce := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalesce=%v", coalesce), func(t *testing.T) {
			var hits atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := hits.Add(1)

				w.Header().Set("Cache-Control", "max-age=60")
				w.Header().Set("ETag", `"e"`)

				switch {
				case n == 1:
					_, _ = io.WriteString(w, `garbage`)
				case n < 4:
					w.WriteHeader(http.StatusServiceUnavailable)
				default:
					_, _ = io.WriteString(w, `{"status":"ok"}`)
				}
			}))
			defer srv.Close()

			opts := []CacheOption{WithFreshness()}
			if coalesce {
				opts = append(opts, WithCoalescing())
			}

			c := New(WithETagCache(NewMemoryCache(10), opts...), WithRetryWait(time.Millisecond, time.Millisecond), WithRetryMax(2))

			do := func() ([]string, error) {
				req, _ := NewRequest(http.MethodGet, srv.URL, nil)

				var seen []string

				req.SetResponseHandler(func(resp *http.Response) error {
					b, _ := io.ReadAll(resp.Body)
					seen = append(seen, fmt.Sprintf("%d %s %s", resp.StatusCode, resp.Header.Get("X-Cache"), b))

					var v map[string]string

					return json.Unmarshal(b, &v)
				})

				resp, err := c.DoRequest(req)
				if resp != nil {
					resp.Body.Close()
				}

				return seen, err
			}
			if _, err := do(); err == nil {
				t.Fatal("want the first Do to fail")
			}

			seen, err := do()
			if err != nil {
				t.Fatalf("second Do: %v (handler saw %q)", err, seen)
			}

			if len(seen) != 1 || seen[0] != `200  {"status":"ok"}` {
				t.Fatalf("second Do's handler saw %q, want one network 200", seen)
			}
		})
	}
}

func TestCoalescingTransportGoexitFailsEveryCaller(t *testing.T) {
	release := make(chan struct{})

	var sent atomic.Int32

	rt := NewCacheTransport(RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if sent.Add(1) == 1 {
			<-release
			runtime.Goexit()
		}

		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok")), ContentLength: 2, Request: r}, nil
	}), NewMemoryCache(1), WithCoalescing())
	co := rt.(*cacheTransport).next.(*coalescer)

	const callers = 3

	errs := make(chan error, callers)
	for range callers {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test/", nil)

			resp, err := rt.RoundTrip(req)
			if resp != nil {
				resp.Body.Close()
			}

			errs <- err
		}()
	}

	waitFor(t, func() bool {
		co.mu.Lock()
		defer co.mu.Unlock()

		for _, call := range co.calls {
			return len(call.parts) == callers
		}

		return false
	})
	close(release)

	for range callers {
		select {
		case err := <-errs:
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %v, want the Goexit as an error", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a caller is still waiting for the call")
		}
	}

	co.mu.Lock()
	left := len(co.calls)
	co.mu.Unlock()

	if left != 0 {
		t.Fatalf("%d calls left behind", left)
	}

	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("later call: %v", err)
	}

	resp.Body.Close()
}

func TestCacheBackendsKeepOtherVersionEntries(t *testing.T) {
	ctx := context.Background()
	entry := &CachedResponse{StatusCode: 200, ETag: `"a"`, Header: http.Header{"Etag": {`"a"`}}, Body: []byte("0123456789"), StoredAt: time.Now()}

	good, err := EncodeCachedResponse("k", entry)
	if err != nil {
		t.Fatal(err)
	}

	corrupt := bytes.Clone(good)
	corrupt[len(corrupt)-1] ^= 1

	t.Run("redis", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			data    []byte
			deleted bool
		}{{"older", withVersion(good, '1'), false}, {"newer", withVersion(good, '3'), false}, {"corrupt", corrupt, false}} {
			fr := newFakeRedis()
			rc := NewRedisCache(fr)

			fr.data[rc.redisKey("k")] = tc.data
			if _, ok, err := rc.Get(ctx, "k"); ok || err != nil {
				t.Fatalf("%s: Get ok=%v err=%v, want a miss", tc.name, ok, err)
			}

			if deleted := len(fr.dels) > 0; deleted != tc.deleted {
				t.Errorf("%s: deleted=%v, want %v", tc.name, deleted, tc.deleted)
			}
		}
	})
	t.Run("disk", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			data    []byte
			removed bool
		}{{"older", withVersion(good, '1'), false}, {"newer", withVersion(good, '3'), false}, {"corrupt", corrupt, true}} {
			d, err := NewDiskCache(t.TempDir(), 0)
			if err != nil {
				t.Fatal(err)
			}

			if err := d.Set(ctx, "k", entry); err != nil {
				t.Fatal(err)
			}

			path := d.path(hashCacheKey("k"))
			if err := os.WriteFile(path, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}

			if _, ok, err := d.Get(ctx, "k"); ok || err != nil {
				t.Fatalf("%s: Get ok=%v err=%v, want a miss", tc.name, ok, err)
			}

			_, statErr := os.Stat(path)
			if removed := errors.Is(statErr, os.ErrNotExist); removed != tc.removed {
				t.Errorf("%s: removed=%v, want %v", tc.name, removed, tc.removed)
			}

			if err := d.Set(ctx, "k", entry); err != nil {
				t.Fatal(err)
			}

			if _, ok, _ := d.Get(ctx, "k"); !ok {
				t.Errorf("%s: no hit after Set", tc.name)
			}
		}
	})
}

func TestDiskCacheCorruptGetKeepsConcurrentSet(t *testing.T) {
	ctx := context.Background()

	d, err := NewDiskCache(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}

	entry := &CachedResponse{StatusCode: 200, ETag: `"a"`, Header: http.Header{"Etag": {`"a"`}}, Body: []byte("ok"), StoredAt: time.Now()}

	path := d.path(hashCacheKey("k"))
	if err := d.Set(ctx, "k", entry); err != nil {
		t.Fatal(err)
	}

	corrupt := append([]byte("GHC2"), make([]byte, 4<<20)...)
	lost := 0

	for range 100 {
		if err := os.WriteFile(path, corrupt, 0o600); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup

		wg.Add(2)
		go func() { defer wg.Done(); _, _, _ = d.Get(ctx, "k") }()
		go func() { defer wg.Done(); _ = d.Set(ctx, "k", entry) }()

		wg.Wait()

		if _, ok, _ := d.Get(ctx, "k"); !ok {
			lost++
		}
	}

	if lost > 0 {
		t.Fatalf("a concurrent Set's entry was removed %d times of 100", lost)
	}
}

func TestCacheBackendGetFitsTheDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"a"`)
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name string
		c    *Client
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{"AttemptTimeout", New(WithETagCache(&hangingCache{MemoryCache: NewMemoryCache(1), hangGet: true}), WithAttemptTimeout(200*time.Millisecond), WithRetryMax(0)),
			func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }},
		{"request deadline", New(WithETagCache(&hangingCache{MemoryCache: NewMemoryCache(1), hangGet: true}), WithAttemptTimeout(0), WithRetryMax(0)),
			func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 200*time.Millisecond)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx()
			defer cancel()

			req, _ := NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			start := time.Now()

			resp, err := tc.c.DoRequest(req)
			if err != nil {
				t.Fatalf("a hanging backend Get used up the deadline: %v after %v", err, time.Since(start))
			}

			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if string(b) != "hello" {
				t.Fatalf("body %q", b)
			}
		})
	}
}

func TestCacheBackendCoolOffAfterTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"a"`)
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	cache := &countingHangingCache{hangingCache: hangingCache{MemoryCache: NewMemoryCache(10), hangGet: true, hangSet: true,
		hangDelete: true}}

	var logs safeBuffer

	rt := NewCacheTransport(nil, cache, WithCacheBackendTimeout(50*time.Millisecond), WithCacheLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	ct := rt.(*cacheTransport)

	var offset atomic.Int64

	ct.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	hc := &http.Client{Transport: rt}
	get := func() {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}
	start := time.Now()

	get()
	ct.wg.Wait()

	for range 4 {
		get()
	}

	if d := time.Since(start); d > 400*time.Millisecond {
		t.Fatalf("5 requests over a dead backend took %v; want about two 50ms timeouts", d)
	}

	ct.wg.Wait()

	if g, s := cache.gets.Load(), cache.sets.Load(); g != 2 || s != 0 {
		t.Fatalf("backend saw %d Gets and %d Sets, want 2 and 0", g, s)
	}

	if n := strings.Count(logs.String(), "skipping"); n != 1 {
		t.Fatalf("logged the cool-off %d times, want once:\n%s", n, logs.String())
	}

	cache.hangGet, cache.hangSet, cache.hangDelete = false, false, false

	offset.Store(int64(time.Minute))
	get()

	if g, s := cache.gets.Load(), cache.sets.Load(); g != 5 || s != 1 {
		t.Fatalf("after the cool-off the backend saw %d Gets and %d Sets, want 5 and 1", g, s)
	}

	if n := strings.Count(logs.String(), "using it again"); n != 1 {
		t.Fatalf("logged the end of the cool-off %d times, want once:\n%s", n, logs.String())
	}
}

func TestCoalescingBodyGoexitIsAnError(t *testing.T) {
	rt := NewCacheTransport(RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1, Header: http.Header{"Etag": {`"a"`}},
			ContentLength: 5, Body: &goexitBody{}, Request: r}, nil
	}), NewMemoryCache(1), WithCoalescing())
	done := make(chan error, 1)

	go func() {
		req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)

		resp, err := rt.RoundTrip(req)
		if err != nil {
			done <- err
			return
		}
		defer resp.Body.Close()

		_, err = io.ReadAll(resp.Body)
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "Goexit") {
			t.Fatalf("read error %v, want one naming the Goexit", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the reader is still blocked")
	}
}

func TestCacheDeletesWhenLookupSkippedOrFailed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		vary   bool
		reload bool
		outage func(ct *cacheTransport, cache *flakyGetCache)
	}{
		{"cool-off", false, false, func(ct *cacheTransport, _ *flakyGetCache) {
			ct.downUntil.Store(ct.now().Add(cacheBackendCoolOff).UnixNano())
		}},
		{"get error", false, false, func(_ *cacheTransport, cache *flakyGetCache) { cache.failGet.Store(true) }},
		{"vary marker, cool-off", true, false, func(ct *cacheTransport, _ *flakyGetCache) {
			ct.downUntil.Store(ct.now().Add(cacheBackendCoolOff).UnixNano())
		}},
		{"reload, cool-off", false, true, func(ct *cacheTransport, _ *flakyGetCache) {
			ct.downUntil.Store(ct.now().Add(cacheBackendCoolOff).UnixNano())
		}},
		{"reload, get error", false, true, func(_ *cacheTransport, cache *flakyGetCache) { cache.failGet.Store(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				gone, failing atomic.Bool
				hits          atomic.Int32
			)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)

				if failing.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}

				if gone.Load() {
					w.WriteHeader(http.StatusNotFound)
					return
				}

				w.Header().Set("ETag", `"a"`)
				w.Header().Set("Cache-Control", "max-age=1")

				if tc.vary {
					w.Header().Set("Vary", "Accept")
				}

				_, _ = io.WriteString(w, "secret")
			}))
			defer srv.Close()

			cache := &flakyGetCache{MemoryCache: NewMemoryCache(10)}
			rt := NewCacheTransport(nil, cache, WithFreshness(), WithStaleWhileRevalidate(time.Hour), WithCacheBackendTimeout(time.Second))
			ct := rt.(*cacheTransport)

			var offset atomic.Int64

			ct.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
			get := func(ctx context.Context) (*http.Response, string) {
				t.Helper()

				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/x", nil)
				req.Header.Set("Accept", "text/plain")

				resp, err := rt.RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}

				b, _ := io.ReadAll(resp.Body)
				resp.Body.Close()

				return resp, string(b)
			}
			get(context.Background())

			if resp, _ := get(context.Background()); resp.Header.Get(HeaderXCache) != "HIT" {
				t.Fatalf("not cached: X-Cache %q", resp.Header.Get(HeaderXCache))
			}

			tc.outage(ct, cache)

			ctx := context.Background()
			if tc.reload {
				ctx = withCacheReload(ctx)

				failing.Store(true)
			} else {
				gone.Store(true)
			}

			resp, _ := get(ctx)
			if !tc.reload && resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status %d, want 404", resp.StatusCode)
			}

			ct.wg.Wait()

			if cache.deletes.Load() == 0 {
				t.Fatal("no Delete was made")
			}

			ct.downUntil.Store(0)
			cache.failGet.Store(false)
			failing.Store(false)
			gone.Store(true)
			offset.Store(int64(10 * time.Second))

			h := hits.Load()

			resp, body := get(context.Background())
			if resp.StatusCode != http.StatusNotFound || hits.Load() != h+1 {
				t.Fatalf("after the outage: status %d, body %q, X-Cache %q; want the origin's 404", resp.StatusCode, body, resp.Header.Get(HeaderXCache))
			}
		})
	}
}

func TestCacheBackendCoolOffNeedsConsecutiveOverruns(t *testing.T) {
	cache := &slowSetCache{MemoryCache: NewMemoryCache(10), setDelay: 60 * time.Millisecond}

	var logs safeBuffer

	rt := NewCacheTransport(nil, cache, WithCacheBackendTimeout(20*time.Millisecond), WithCacheLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	ct := rt.(*cacheTransport)
	req, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	slow := &CachedResponse{StatusCode: 200, Header: http.Header{"X-Slow": {"1"}}}
	fast := &CachedResponse{StatusCode: 200, Header: http.Header{}}

	ctx := context.Background()
	for range cacheBackendCoolOffAfter - 1 {
		ct.set(ctx, "k", req, slow)
	}

	ct.set(ctx, "k", req, fast)

	for range cacheBackendCoolOffAfter - 1 {
		ct.set(ctx, "k", req, slow)
	}

	if ct.backendDown(ctx) {
		t.Fatalf("cool-off after fewer than %d consecutive overruns", cacheBackendCoolOffAfter)
	}

	if _, ok, _ := cache.Get(ctx, "k"); !ok {
		t.Fatal("the late Set was lost")
	}

	ct.set(ctx, "k", req, slow)

	if !ct.backendDown(ctx) {
		t.Fatalf("no cool-off after %d consecutive overruns", cacheBackendCoolOffAfter)
	}

	if n := strings.Count(logs.String(), "skipping"); n != 1 {
		t.Fatalf("logged the cool-off %d times, want once:\n%s", n, logs.String())
	}
}

func TestCacheBackendCappedGetCountsTowardsCoolOff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	cache := &countingHangingCache{hangingCache: hangingCache{MemoryCache: NewMemoryCache(10), hangGet: true}}

	c := New(WithETagCache(cache), WithAttemptTimeout(200*time.Millisecond), WithRetryMax(0))
	for range cacheBackendCoolOffAfter + 3 {
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}

		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}

	if g, want := cache.gets.Load(), int32(2*((cacheBackendCoolOffAfter+1)/2)); g != want {
		t.Fatalf("backend saw %d Gets, want %d before the cool-off", g, want)
	}
}

func TestCacheBlindDeleteDoesNotBlockTheRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cache := &hangingCache{MemoryCache: NewMemoryCache(1), hangGet: true, hangDelete: true}
	c := New(WithETagCache(cache), WithAttemptTimeout(400*time.Millisecond), WithRetryMax(0))

	for i := range 3 {
		start := time.Now()

		resp, err := c.Get(srv.URL + "/x")
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}

		resp.Body.Close()

		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("request %d: status %d, want 404", i, resp.StatusCode)
		}

		if d := time.Since(start); d > 350*time.Millisecond {
			t.Fatalf("request %d took %v: the delete blocked it", i, d)
		}
	}

	c.HTTPClient.Transport.(*cacheTransport).wg.Wait()
}

type hangingCache struct {
	*MemoryCache
	hangGet, hangSet, hangDelete bool
}

func (c *hangingCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if c.hangGet {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}

	return c.MemoryCache.Get(ctx, key)
}

func (c *hangingCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	if c.hangSet {
		<-ctx.Done()
		return ctx.Err()
	}

	return c.MemoryCache.Set(ctx, key, r)
}

func (c *hangingCache) Add(ctx context.Context, key string, r *CachedResponse) (bool, error) {
	if c.hangSet {
		<-ctx.Done()
		return false, ctx.Err()
	}

	return c.MemoryCache.Add(ctx, key, r)
}

func (c *hangingCache) Delete(ctx context.Context, key string) error {
	if c.hangDelete {
		<-ctx.Done()
		return ctx.Err()
	}

	return c.MemoryCache.Delete(ctx, key)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting")
		}

		time.Sleep(time.Millisecond)
	}
}

type panickingBody struct{}

func (panickingBody) Read([]byte) (int, error) { panic("body boom") }

func (panickingBody) Close() error { return nil }

type setCountingCache struct {
	*MemoryCache
	mu   sync.Mutex
	sets map[string]int
}

func (c *setCountingCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	c.mu.Lock()
	c.sets[key]++
	c.mu.Unlock()

	return c.MemoryCache.Set(ctx, key, r)
}

type blockingBody struct {
	first   bool
	unblock chan struct{}
	once    sync.Once
}

func (b *blockingBody) Read(p []byte) (int, error) {
	if !b.first {
		b.first = true
		return copy(p, "he"), nil
	}

	<-b.unblock

	return copy(p, "llo"), io.EOF
}

func (b *blockingBody) Close() error { b.once.Do(func() { close(b.unblock) }); return nil }

type failingAfterBody struct {
	data []byte
	off  int
}

func (b *failingAfterBody) Read(p []byte) (int, error) {
	if b.off >= len(b.data) {
		return 0, errors.New("stream error: RST_STREAM")
	}

	n := copy(p, b.data[b.off:])
	b.off += n

	return n, nil
}

func (b *failingAfterBody) Close() error { return nil }

func withVersion(data []byte, v byte) []byte {
	out := bytes.Clone(data)
	out[len(codecMagic)-1] = v

	return out
}

type countingHangingCache struct {
	hangingCache
	gets, sets atomic.Int32
}

func (c *countingHangingCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	c.gets.Add(1)
	return c.hangingCache.Get(ctx, key)
}

func (c *countingHangingCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	c.sets.Add(1)
	return c.hangingCache.Set(ctx, key, r)
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.String()
}

type goexitBody struct{ reads atomic.Int32 }

func (b *goexitBody) Read(p []byte) (int, error) {
	if b.reads.Add(1) > 1 {
		runtime.Goexit()
	}

	return copy(p, "he"), nil
}

func (b *goexitBody) Close() error { return nil }

type flakyGetCache struct {
	*MemoryCache
	failGet atomic.Bool
	deletes atomic.Int32
}

func (c *flakyGetCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	if c.failGet.Load() {
		return nil, false, errors.New("backend unavailable")
	}

	return c.MemoryCache.Get(ctx, key)
}

func (c *flakyGetCache) Delete(ctx context.Context, key string) error {
	c.deletes.Add(1)
	return c.MemoryCache.Delete(ctx, key)
}

type slowSetCache struct {
	*MemoryCache
	setDelay time.Duration
}

func (c *slowSetCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	if r.Header.Get("X-Slow") != "" {
		time.Sleep(c.setDelay)
	}

	return c.MemoryCache.Set(ctx, key, r)
}
