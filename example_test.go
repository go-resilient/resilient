package resilient_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-resilient/resilient"
)

func ExampleNew() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		fmt.Fprint(w, "hello")
	}))
	defer srv.Close()

	c := resilient.New(
		resilient.WithRetryMax(3),
		resilient.WithRetryWait(10*time.Millisecond, 100*time.Millisecond),
		resilient.WithTimeout(10*time.Second),
		resilient.WithAttemptTimeout(2*time.Second),
	)

	resp, err := c.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Println(resp.StatusCode, string(body), "after", hits.Load(), "attempts")
	// Output: 200 hello after 2 attempts
}

func ExampleClient_Get() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "hello, ", r.URL.Query().Get("name"))
	}))
	defer srv.Close()

	c := resilient.New()

	resp, err := c.Get(srv.URL + "/?name=gopher")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Println(resp.StatusCode, string(body))
	// Output: 200 hello, gopher
}

func ExampleClient_DoRequest() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Printf("attempt %d got %q\n", hits.Add(1), body)

		if hits.Load() == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}

		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond))

	req, err := resilient.NewRequest(http.MethodPost, srv.URL+"/orders", []byte(`{"item":"book"}`))
	if err != nil {
		fmt.Println(err)
		return
	}

	req.Header.Set(resilient.HeaderContentType, "application/json")
	req.Header.Set(resilient.HeaderIdempotencyKey, "order-42")

	resp, err := c.DoRequest(req)
	if err != nil {
		fmt.Println(err)
		return
	}

	resp.Body.Close()
	fmt.Println(resp.StatusCode)
	// Output:
	// attempt 1 got "{\"item\":\"book\"}"
	// attempt 2 got "{\"item\":\"book\"}"
	// 201
}

func ExampleClient_Do() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s %s", r.Method, body)
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond))

	req, err := http.NewRequest(http.MethodPut, srv.URL, strings.NewReader("v2"))
	if err != nil {
		fmt.Println(err)
		return
	}

	resp, err := c.Do(req)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Println(string(body))
	// Output: PUT v2
}

func ExampleClient_StandardClient() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	}))
	defer srv.Close()

	std := resilient.New().StandardClient()

	resp, err := std.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}

	resp.Body.Close()
	fmt.Println(resp.StatusCode)
	// Output: 200
}

func ExampleHTTPClient() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "pong")
	}))
	defer srv.Close()

	ping := func(hc resilient.HTTPClient) {
		resp, err := hc.Get(srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)
		fmt.Printf("%T: %s\n", hc, body)
	}
	ping(http.DefaultClient)
	ping(resilient.New())
	// Output:
	// *http.Client: pong
	// *resilient.Client: pong
}

func ExampleRetryError() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Reason", "maintenance")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "back soon")
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithRetryMax(2), resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond))
	_, err := c.Get(srv.URL)

	var re *resilient.RetryError
	if errors.As(err, &re) {
		fmt.Println("attempts:", re.Attempts)
		fmt.Println("status:", re.StatusCode)
		fmt.Println("reason:", re.Header.Get("X-Reason"))
		fmt.Println("body:", string(re.Body))
	}
	// Output:
	// attempts: 3
	// status: 503
	// reason: maintenance
	// body: back soon
}

func ExampleWithETagCache() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"v1"`)

		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		fmt.Fprint(w, "hello")
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100)))
	for range 2 {
		resp, err := c.Get(srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Println(resp.StatusCode, string(body), resilient.FromCache(resp))
	}
	// Output:
	// 200 hello false
	// 200 hello true
}

func ExampleWithFreshness() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		fmt.Fprint(w, "hello")
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100), resilient.WithFreshness()))
	for range 2 {
		resp, err := c.Get(srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("%s X-Cache=%q\n", body, resp.Header.Get(resilient.HeaderXCache))
	}

	fmt.Println("server hits:", hits.Load())
	// Output:
	// hello X-Cache=""
	// hello X-Cache="HIT"
	// server hits: 1
}

func ExampleWithHeuristicFreshness() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set(resilient.HeaderLastModified, time.Now().AddDate(0, 0, -30).UTC().Format(http.TimeFormat))
		http.Error(w, "no such page", http.StatusNotFound)
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100), resilient.WithHeuristicFreshness(0.1, 24*time.Hour)))
	for _, get := range []func(string) (*http.Response, error){c.Get, c.Get, c.Head} {
		resp, err := get(srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		fmt.Printf("%s %d X-Cache=%q\n", resp.Request.Method, resp.StatusCode, resp.Header.Get(resilient.HeaderXCache))
	}

	fmt.Println("server hits:", hits.Load())
	// Output:
	// GET 404 X-Cache=""
	// GET 404 X-Cache="HIT"
	// HEAD 404 X-Cache="HIT"
	// server hits: 1
}

func ExampleWithETagCache_onlyIfCached() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(resilient.HeaderETag, `"v1"`)
		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		fmt.Fprint(w, "hello")
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100)))
	get := func() {
		req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
		if err != nil {
			fmt.Println(err)
			return
		}

		req.Header.Set(resilient.HeaderCacheControl, "only-if-cached")

		resp, err := c.Do(req)
		if err != nil {
			fmt.Println(err)
			return
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("%d %t %q\n", resp.StatusCode, resilient.FromCache(resp), body)
	}

	get()

	resp, err := c.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	get()
	// Output:
	// 504 false ""
	// 200 true "hello"
}

func ExampleClient_PurgeCache() {
	var version atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		fmt.Fprint(w, "v", version.Load())
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100), resilient.WithFreshness()))
	get := func() {
		resp, err := c.Get(srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Println(string(body), resilient.FromCache(resp))
	}

	get()
	version.Store(1)
	get()

	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err := c.PurgeCache(req); err != nil {
		fmt.Println(err)
		return
	}

	get()
	// Output:
	// v0 false
	// v0 true
	// v1 false
}

func ExampleClient_ClearCache() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		fmt.Fprint(w, r.URL.Path)
	}))
	defer srv.Close()

	mem := resilient.NewMemoryCache(100)

	c := resilient.New(resilient.WithETagCache(mem, resilient.WithFreshness()))
	for _, path := range []string{"/a", "/b"} {
		resp, err := c.Get(srv.URL + path)
		if err != nil {
			fmt.Println(err)
			return
		}

		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	fmt.Println("entries:", mem.Len())

	if err := c.ClearCache(context.Background()); err != nil {
		fmt.Println(err)
		return
	}

	fmt.Println("entries:", mem.Len())

	err := resilient.New().ClearCache(context.Background())
	fmt.Println(errors.Is(err, resilient.ErrNoCache))
	// Output:
	// entries: 4
	// entries: 0
	// true
}

func ExampleContextWithoutCache() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(resilient.HeaderCacheControl, "max-age=60")
		fmt.Fprint(w, "hit ", hits.Add(1))
	}))
	defer srv.Close()

	c := resilient.New(resilient.WithETagCache(resilient.NewMemoryCache(100), resilient.WithFreshness()))
	for _, ctx := range []context.Context{
		context.Background(),
		context.Background(),
		resilient.ContextWithoutCache(context.Background()),
	} {
		resp, err := c.GetWithContext(ctx, srv.URL)
		if err != nil {
			fmt.Println(err)
			return
		}

		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Println(string(body), resilient.FromCache(resp))
	}
	// Output:
	// hit 1 false
	// hit 1 true
	// hit 2 false
}

func ExampleWithAttemptHook() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}

		fmt.Fprint(w, "ok")
	}))
	defer srv.Close()

	c := resilient.New(
		resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond),
		resilient.WithAttemptHook(func(ctx context.Context, info resilient.AttemptInfo) {
			fmt.Printf("attempt %d: status %d, sent %t, retrying %t\n",
				info.Attempt, info.StatusCode, info.Sent, info.Retrying)
		}),
	)

	resp, err := c.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}

	resp.Body.Close()
	// Output:
	// attempt 0: status 429, sent true, retrying true
	// attempt 1: status 429, sent true, retrying true
	// attempt 2: status 200, sent true, retrying false
}

func ExampleAttemptFromContext() {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println("server saw X-Attempt:", r.Header.Get("X-Attempt"))

		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	tagAttempt := func(next http.RoundTripper) http.RoundTripper {
		return resilient.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			if n, ok := resilient.AttemptFromContext(req.Context()); ok {
				req = req.Clone(req.Context())
				req.Header.Set("X-Attempt", strconv.Itoa(n))
			}

			return next.RoundTrip(req)
		})
	}

	c := resilient.New(resilient.WithRetryWait(time.Millisecond, 10*time.Millisecond), resilient.WithMiddleware(tagAttempt))

	resp, err := c.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}

	resp.Body.Close()
	// Output:
	// server saw X-Attempt: 0
	// server saw X-Attempt: 1
}

func ExampleMiddleware() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, r.Header.Get("X-Tenant"))
	}))
	defer srv.Close()

	logging := func(next http.RoundTripper) http.RoundTripper {
		return resilient.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			fmt.Println("->", req.Method, req.URL.Path)

			resp, err := next.RoundTrip(req)
			if err == nil {
				fmt.Println("<-", resp.StatusCode)
			}

			return resp, err
		})
	}
	tenant := func(id string) resilient.Middleware {
		return func(next http.RoundTripper) http.RoundTripper {
			return resilient.RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				req = req.Clone(req.Context())
				req.Header.Set("X-Tenant", id)

				return next.RoundTrip(req)
			})
		}
	}

	c := resilient.New(resilient.WithMiddleware(logging, tenant("acme")))

	resp, err := c.Get(srv.URL + "/whoami")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Println("tenant:", string(body))
	// Output:
	// -> GET /whoami
	// <- 200
	// tenant: acme
}

func ExampleWithProxyURL() {
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "proxied ", r.URL)
	}))
	defer proxy.Close()

	c := resilient.New(resilient.WithProxyURL(proxy.URL))

	resp, err := c.Get("http://example.com/")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	fmt.Println(string(body))
	// Output: proxied http://example.com/
}

func ExampleWithSSRFGuard() {
	c := resilient.New(resilient.WithSSRFGuard(
		resilient.WithSSRFAllow(netip.MustParsePrefix("10.20.0.0/16")),
	))
	_, err := c.Get("http://169.254.169.254/latest/meta-data/")
	fmt.Println(errors.Is(err, resilient.ErrSSRFBlocked))
	// Output: true
}

func ExampleClient_Clone() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") }))
	defer srv.Close()

	internal := resilient.New(resilient.WithHeader("User-Agent", "example"))
	// The same settings, but refusing internal addresses: for URLs that users supply.
	untrusted := internal.Clone(resilient.WithSSRFGuard(resilient.WithSSRFNoProxy()))

	_, err := untrusted.Get(srv.URL)
	fmt.Println(errors.Is(err, resilient.ErrSSRFBlocked))

	resp, err := internal.Get(srv.URL)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer resp.Body.Close()

	fmt.Println(resp.Status)
	// Output:
	// true
	// 200 OK
}

func ExampleNewSSRFTransport() {
	hc := &http.Client{Transport: resilient.NewSSRFTransport(nil, resilient.WithSSRFNoProxy())}
	_, err := hc.Get("http://169.254.169.254/latest/meta-data/")
	fmt.Println(errors.Is(err, resilient.ErrSSRFBlocked))
	// Output: true
}
