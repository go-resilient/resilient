package resilient

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoalescingConcurrentGets(t *testing.T) {
	testCases := []struct {
		name         string
		cacheOptions []CacheOption
		callers      int
		expectedHits int32
	}{
		{name: "merged into one request", cacheOptions: nil, callers: 5, expectedHits: 1},
		{
			name:         "oversize body streamed by one caller while the others send their own",
			cacheOptions: []CacheOption{WithMaxBodySize(3)},
			callers:      3,
			expectedHits: 3,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			url, hits, arrived, release := gatedServer(t, "hello")

			opts := append([]CacheOption{WithCoalescing()}, tc.cacheOptions...)
			hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), opts...)}

			var wg sync.WaitGroup

			bodies := make([]string, tc.callers)
			for i := range tc.callers {
				wg.Add(1)
				go func() {
					defer wg.Done()

					resp, err := hc.Get(url)
					if !assert.NoError(t, err) {
						return
					}

					b, _ := io.ReadAll(resp.Body)
					resp.Body.Close()

					bodies[i] = string(b)
				}()
			}

			<-arrived
			time.Sleep(100 * time.Millisecond)
			close(release)
			wg.Wait()

			for i, b := range bodies {
				assert.Equalf(t, "hello", b, "caller %d", i)
			}

			require.Equal(t, tc.expectedHits, hits.Load(), "network requests")
		})
	}
}

func TestCoalescingOffByDefault(t *testing.T) {
	url, hits, arrived, release := gatedServer(t, "hello")
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10))}
	concurrentGets(t, hc, url, 3)

	for range 3 {
		<-arrived
	}

	close(release)
	require.Equal(t, int32(3), hits.Load(), "hits without WithCoalescing")
}

func TestCoalescingWaiterCanCancel(t *testing.T) {
	url, hits, arrived, release := gatedServer(t, "hello")
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}
	first := make(chan string)

	go func() {
		resp, err := hc.Get(url)
		if err != nil {
			first <- err.Error()
			return
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		first <- string(b)
	}()

	<-arrived

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	_, err := hc.Do(req)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the waiter wants its own deadline")
	close(release)
	require.Equal(t, "hello", <-first, "first caller's body")
	require.Equal(t, int32(1), hits.Load(), "network requests")
}

func TestCoalescingCancelsAbandonedRequest(t *testing.T) {
	cancelled := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(cancelled)
	}))
	defer srv.Close()

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	_, _ = hc.Do(req)

	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "the shared request kept running after every waiter gave up")
	}
}

func TestCoalescingSharesErrors(t *testing.T) {
	var hits atomic.Int32

	arrived := make(chan struct{}, 10)
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		arrived <- struct{}{}

		<-release

		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	}))
	defer srv.Close()

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	var (
		wg   sync.WaitGroup
		errs atomic.Int32
	)

	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			if resp, err := hc.Get(srv.URL); err != nil {
				errs.Add(1)
			} else {
				resp.Body.Close()
			}
		}()
	}

	<-arrived
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	require.Equal(t, int32(1), hits.Load(), "network requests")
	require.Equal(t, int32(3), errs.Load(), "callers given the error")
}

func TestCoalescingDoesNotBufferStreams(t *testing.T) {
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := hc.Do(req)
	require.NoError(t, err, "headers of a stream must arrive without waiting for its end")
	resp.Body.Close()
}

func TestCoalescerJoinAfterCancel(t *testing.T) {
	var calls atomic.Int32

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		started <- struct{}{}

		if calls.Add(1) == 1 {
			<-req.Context().Done()
			<-release

			return nil, req.Context().Err()
		}

		return textResponse(req, "ok"), nil
	})
	c := newCoalescer(next, 1<<20)
	ctxA, cancelA := context.WithCancel(context.Background())
	reqA, _ := http.NewRequestWithContext(ctxA, http.MethodGet, "http://x.test/a", nil)
	errA := make(chan error, 1)

	go func() { _, err := c.RoundTrip(reqA); errA <- err }()

	<-started
	cancelA()
	require.ErrorIs(t, <-errA, context.Canceled, "A")

	reqB, _ := http.NewRequest(http.MethodGet, "http://x.test/a", nil)
	bodyB := make(chan string, 1)

	go func() {
		resp, err := c.RoundTrip(reqB)
		if err != nil {
			bodyB <- "error: " + err.Error()
			return
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		bodyB <- string(b)
	}()

	time.Sleep(50 * time.Millisecond)
	close(release)

	select {
	case b := <-bodyB:
		require.Equal(t, "ok", b, "B's context is live, so it must not join A's cancelled call")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "B never returned")
	}
}

func TestCoalescerLegacyCancelIsOwn(t *testing.T) {
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		arrived <- struct{}{}

		select {
		//nolint:staticcheck // Exercises support for the deprecated Request.Cancel.
		case <-req.Cancel:
			return nil, errors.New("net/http: request canceled")
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-release:
			return textResponse(req, "ok"), nil
		}
	})
	c := newCoalescer(next, 1<<20)
	cancelA := make(chan struct{})
	reqA, _ := http.NewRequest(http.MethodGet, "http://x.test/a", nil)
	//nolint:staticcheck // Exercises support for the deprecated Request.Cancel.
	reqA.Cancel = cancelA
	errA := make(chan error, 1)

	go func() {
		resp, err := c.RoundTrip(reqA)
		if err == nil {
			resp.Body.Close()
		}

		errA <- err
	}()

	<-arrived

	reqB, _ := http.NewRequest(http.MethodGet, "http://x.test/a", nil)
	bodyB := make(chan string, 1)

	go func() {
		resp, err := c.RoundTrip(reqB)
		if err != nil {
			bodyB <- "error: " + err.Error()
			return
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		bodyB <- string(b)
	}()

	time.Sleep(50 * time.Millisecond)
	close(cancelA)

	select {
	case err := <-errA:
		require.EqualError(t, err, "net/http: request canceled", "A")
	case <-time.After(time.Second):
		require.FailNow(t, "closing A's Cancel channel did not end A's wait")
	}

	close(release)
	require.Equal(t, "ok", <-bodyB, "only A's Cancel channel was closed")
}

func TestCoalescingHTTPClientTimeoutIsOwn(t *testing.T) {
	url, hits, arrived, release := gatedServer(t, "hello")
	rt := NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())
	short := &http.Client{Transport: rt, Timeout: 100 * time.Millisecond}
	patient := &http.Client{Transport: rt}
	shortErr := make(chan error, 1)

	go func() {
		resp, err := short.Get(url)
		if err == nil {
			resp.Body.Close()
		}

		shortErr <- err
	}()

	<-arrived

	patientBody := make(chan string, 1)

	go func() {
		resp, err := patient.Get(url)
		if err != nil {
			patientBody <- "error: " + err.Error()
			return
		}

		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		patientBody <- string(b)
	}()

	require.Error(t, <-shortErr, "the client with a 100ms Timeout should have timed out")
	close(release)
	require.Equal(t, "hello", <-patientBody, "another client's Timeout must not cancel the patient client's request")
	require.Equal(t, int32(1), hits.Load(), "network requests")
}

func TestCoalescingStreamOwnerTimeout(t *testing.T) {
	testCases := []struct {
		name         string
		cacheOptions []CacheOption
		serve        func(http.ResponseWriter)
	}{
		{
			name: "event-stream",
			serve: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: 1\n\n")
			},
		},
		{
			name:         "over limit",
			cacheOptions: []CacheOption{WithMaxBodySize(1024)},
			serve: func(w http.ResponseWriter) {
				w.Header().Set("Content-Length", "4096")
				_, _ = w.Write(make([]byte, 100))
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			url, _ := stallingServer(t, tc.serve)
			c := New(WithTimeout(200*time.Millisecond),
				WithETagCache(NewMemoryCache(10), append([]CacheOption{WithCoalescing()}, tc.cacheOptions...)...))
			resp, err := c.Get(url)
			require.NoError(t, err)

			defer resp.Body.Close()

			readErr := make(chan error, 1)

			go func() {
				_, err := io.Copy(io.Discard, resp.Body)
				readErr <- err
			}()

			select {
			case err := <-readErr:
				require.ErrorIs(t, err, context.DeadlineExceeded, "read err, want the Timeout's")
			case <-time.After(time.Second):
				require.FailNow(t, "Client.Timeout did not interrupt a blocked read of a coalesced stream")
			}
		})
	}
}

func TestCoalescingAbandonedStreamCancelled(t *testing.T) {
	url, cancelled := stallingServer(t, func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: 1\n\n")
	})
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	cancel()

	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "the stream's only caller gave up, but the shared request kept running")
	}
}

func TestCoalescingHeadersBeforeBody(t *testing.T) {
	url, _ := stallingServer(t, func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", "10240")
		_, _ = w.Write(bytes.Repeat([]byte("a"), 1024))
	})
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := hc.Do(req)
	require.NoError(t, err, "headers must arrive without waiting for the body")

	defer resp.Body.Close()

	_, err = io.ReadFull(resp.Body, make([]byte, 1024))
	require.NoError(t, err, "reading the first KiB")
}

func TestCoalescingAttemptTimeoutSlowBody(t *testing.T) {
	const size = 10 * 1024

	url, hits, _ := trickleServer(t, size, nil)
	c := New(WithRetryWait(time.Millisecond, time.Millisecond), WithRetryMax(2),
		WithAttemptTimeout(100*time.Millisecond), WithETagCache(NewMemoryCache(10), WithCoalescing()))
	resp, err := c.Get(url)
	require.NoErrorf(t, err, "after %d requests; AttemptTimeout must stop at headers", hits.Load())
	b, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Len(t, b, size)
	require.Equal(t, int32(1), hits.Load(), "network requests")
}

func TestCoalescingGzipStreamHeaders(t *testing.T) {
	url, _ := stallingServer(t, func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Encoding", "gzip")
		zw := gzip.NewWriter(w)
		_, _ = io.WriteString(zw, `{"n":1}`+"\n")
		zw.Flush()
	})
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := hc.Do(req)
	require.NoError(t, err, "a decompressed stream's headers must arrive before it ends")

	defer resp.Body.Close()

	require.True(t, resp.Uncompressed, "the transport did not decompress the body; the test needs it to")
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, `{"n":1}`+"\n", line)
}

func TestCoalescingUpgradeNotCoalesced(t *testing.T) {
	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		conn, brw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
		brw.Flush()

		_, _ = io.Copy(io.Discard, conn)
	}))
	t.Cleanup(srv.Close)

	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "test")

			resp, err := hc.Do(req)
			if !assert.NoError(t, err, "upgrade") {
				return
			}
			defer resp.Body.Close()

			assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
			assert.Implements(t, (*io.ReadWriteCloser)(nil), resp.Body, "want the connection as the body")
		}()
	}

	wg.Wait()
	require.Equal(t, int32(2), hits.Load(), "an upgrade is never shared")
}

func TestCoalescingSharedReaderCancelIsOwn(t *testing.T) {
	const size = 10 * 1024

	release := make(chan struct{})
	url, hits, arrived := trickleServer(t, size, release)
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing())}

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	type got struct {
		resp *http.Response
		err  error
	}

	gotA := make(chan got, 1)

	go func() {
		req, _ := http.NewRequestWithContext(ctxA, http.MethodGet, url, nil)

		resp, err := hc.Do(req)
		gotA <- got{resp, err}
	}()

	<-arrived

	bodyB := make(chan string, 1)

	go func() {
		resp, err := hc.Get(url)
		if err != nil {
			bodyB <- "error: " + err.Error()
			return
		}

		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()

		if err != nil {
			bodyB <- "error: " + err.Error()
			return
		}

		bodyB <- string(b)
	}()

	time.Sleep(100 * time.Millisecond)
	close(release)

	a := <-gotA

	require.NoError(t, a.err)
	defer a.resp.Body.Close()

	_, err := io.ReadFull(a.resp.Body, make([]byte, 1024))
	require.NoError(t, err, "A's first KiB")
	cancelA()

	start := time.Now()
	_, err = io.ReadAll(a.resp.Body)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.Canceled, "A's read after cancelling wants its own context.Canceled")
	require.LessOrEqual(t, elapsed, 500*time.Millisecond, "A's read after cancelling must return at once")
	require.Len(t, <-bodyB, size, "B wants the whole body although A cancelled")
	require.Equal(t, int32(1), hits.Load(), "network requests")
}

func TestCoalescingOversizeDecompressedShared(t *testing.T) {
	const limit = 4096

	want := make([]byte, 3*limit)
	for i := range want {
		want[i] = byte('a' + i%26)
	}

	transport := func() *http.Client {
		return &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing(), WithMaxBodySize(limit))}
	}

	t.Run("both read", func(t *testing.T) {
		url, hits, arrived, release, _ := gzipServer(t, want, false)
		resps := coalescedPair(t, transport(), url, arrived, release)
		require.Equal(t, int32(1), hits.Load(), "a decompressed body over the limit is still shared")

		var slow []byte

		done := make(chan error, 1)
		go func() {
			buf := make([]byte, 512)
			for {
				n, err := resps[1].Body.Read(buf)
				slow = append(slow, buf[:n]...)

				if err != nil {
					if err == io.EOF {
						err = nil
					}

					done <- err

					return
				}

				time.Sleep(time.Millisecond)
			}
		}()

		fast, err := io.ReadAll(resps[0].Body)
		require.NoError(t, err, "fast reader")
		require.Equal(t, want, fast, "fast reader")
		require.NoError(t, <-done, "slow reader")
		require.Equal(t, want, slow, "slow reader")
	})
	t.Run("one closes early", func(t *testing.T) {
		url, hits, arrived, release, _ := gzipServer(t, want, false)
		resps := coalescedPair(t, transport(), url, arrived, release)
		_, _ = resps[0].Body.Read(make([]byte, 100))
		resps[0].Body.Close()
		got, err := io.ReadAll(resps[1].Body)
		require.NoError(t, err, "the other caller")
		require.Equal(t, want, got, "the other caller")
		require.Equal(t, int32(1), hits.Load(), "network requests")
	})
	t.Run("both close", func(t *testing.T) {
		url, hits, arrived, release, cancelled := gzipServer(t, want, true)

		resps := coalescedPair(t, transport(), url, arrived, release)
		for _, resp := range resps {
			_, _ = resp.Body.Read(make([]byte, 100))
			resp.Body.Close()
		}

		select {
		case <-cancelled:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "both callers closed their bodies, but the shared request kept running")
		}

		require.Equal(t, int32(1), hits.Load(), "network requests")
	})
}

func TestCoalescerTrailersPreserved(t *testing.T) {
	release := make(chan struct{})
	next, calls := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		resp := bodyResponse(req, 11, nil)
		resp.Body = &trailerBody{r: iotest.OneByteReader(strings.NewReader("hello world")), resp: resp}

		return resp, nil
	})
	c := newCoalescer(next, 1<<20)

	a, b := joinTwo(t, c, context.Background(), release)
	for i, resp := range []*http.Response{a, b} {
		got, err := io.ReadAll(resp.Body)
		require.NoErrorf(t, err, "caller %d", i)
		require.Equalf(t, "hello world", string(got), "caller %d", i)
		require.Equalf(t, "abc", resp.Trailer.Get("X-Checksum"), "caller %d: trailer X-Checksum after EOF", i)
	}

	require.Equal(t, int32(1), calls.Load(), "next calls")
}

func TestCoalescerSilentReaderReleasesPump(t *testing.T) {
	const limit = 1024

	release := make(chan struct{})
	want := bytes.Repeat([]byte("z"), 3*limit)
	next, calls := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		resp := bodyResponse(req, -1, io.NopCloser(bytes.NewReader(want)))
		resp.Uncompressed = true

		return resp, nil
	})
	c := newCoalescer(next, limit)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	_, b := joinTwo(t, c, ctxA, release)
	require.Equal(t, int32(1), calls.Load(), "a decompressed body over the limit is still shared")

	type got struct {
		body []byte
		err  error
	}

	done := make(chan got, 1)

	go func() {
		body, err := io.ReadAll(b.Body)
		done <- got{body, err}
	}()

	select {
	case <-done:
		require.FailNow(t, "B read to the end while A, holding the start of the body, never read: the pump did not pause")
	case <-time.After(100 * time.Millisecond):
	}

	cancelA()

	select {
	case g := <-done:
		require.NoError(t, g.err, "B")
		require.Equal(t, want, g.body, "B")
	case <-time.After(time.Second):
		require.FailNow(t, "B still waits after the silent reader's context ended")
	}
}

func TestCoalescerBodyErrorReachesEveryReader(t *testing.T) {
	release := make(chan struct{})
	next, _ := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		body := io.MultiReader(strings.NewReader("hello"), iotest.ErrReader(io.ErrUnexpectedEOF))
		return bodyResponse(req, 10, io.NopCloser(body)), nil
	})
	c := newCoalescer(next, 1<<20)

	a, b := joinTwo(t, c, context.Background(), release)
	for i, resp := range []*http.Response{a, b} {
		got, err := io.ReadAll(resp.Body)
		require.Equalf(t, "hello", string(got), "caller %d wants the bytes before the failure", i)
		require.ErrorIsf(t, err, io.ErrUnexpectedEOF, "caller %d", i)
	}
}

func TestCoalescerLateCallerSendsOwnRequest(t *testing.T) {
	release := make(chan struct{})
	close(release)

	pr, pw := io.Pipe()
	next, calls := gatedNext(release, func(n int32, req *http.Request) (*http.Response, error) {
		if n == 1 {
			return bodyResponse(req, 5, pr), nil
		}

		return textResponse(req, "again"), nil
	})
	c := newCoalescer(next, 1<<20)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	reqA, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://x.test/late", nil)
	a, err := c.RoundTrip(reqA)
	require.NoError(t, err, "A: headers must arrive before the body")

	defer a.Body.Close()

	reqB, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://x.test/late", nil)
	b, err := c.RoundTrip(reqB)
	require.NoError(t, err)

	got, _ := io.ReadAll(b.Body)
	require.Equal(t, "again", string(got), "the late caller wants its own request")
	require.Equal(t, int32(2), calls.Load(), "next calls")
	b.Body.Close()

	go func() { _, _ = io.WriteString(pw, "first"); pw.Close() }()

	got, err = io.ReadAll(a.Body)
	require.NoError(t, err, "A")
	require.Equal(t, "first", string(got), "A")
	a.Body.Close()
	c.mu.Lock()
	defer c.mu.Unlock()

	require.Empty(t, c.calls, "calls still mapped after every caller finished")
}

func TestCoalescerSharedBodyCloseIsOwn(t *testing.T) {
	release := make(chan struct{})
	pr, pw := io.Pipe()
	src := &recordingBody{Reader: pr}

	var sentCtx context.Context

	next, _ := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		sentCtx = req.Context()
		context.AfterFunc(req.Context(), func() { pr.CloseWithError(context.Canceled) })

		return bodyResponse(req, 10, src), nil
	})
	c := newCoalescer(next, 1<<20)
	a, b := joinTwo(t, c, context.Background(), release)
	a.Body.Close()
	require.NoError(t, a.Body.Close(), "second Close")
	_, err := a.Body.Read(make([]byte, 1))
	require.ErrorIs(t, err, http.ErrBodyReadAfterClose, "Read after Close")
	require.NoError(t, sentCtx.Err(), "closing one caller's body (twice) cancelled the shared request")
	require.False(t, src.closed.Load(), "closing one caller's body (twice) closed the shared body")

	go func() { _, _ = io.WriteString(pw, "0123456789"); pw.Close() }()

	got, err := io.ReadAll(b.Body)
	require.NoError(t, err, "B")
	require.Equal(t, "0123456789", string(got), "B")
	b.Body.Close()
	eventually(t, src.closed.Load, "the shared body was never closed")
}

func TestCoalescerLastCloseCancels(t *testing.T) {
	release := make(chan struct{})
	pr, _ := io.Pipe()
	src := &recordingBody{Reader: pr}

	var sentCtx context.Context

	next, _ := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		sentCtx = req.Context()
		context.AfterFunc(req.Context(), func() { pr.CloseWithError(context.Canceled) })

		return bodyResponse(req, 10, src), nil
	})
	c := newCoalescer(next, 1<<20)
	a, b := joinTwo(t, c, context.Background(), release)
	a.Body.Close()
	b.Body.Close()
	eventually(t, func() bool { return sentCtx.Err() != nil && src.closed.Load() },
		"every caller closed its body, but the shared request was not cancelled and closed")
}

func TestCoalescerGiveUpAsHeadersArrive(t *testing.T) {
	testCases := []struct {
		name          string
		contentLength int64
	}{
		{name: "known length", contentLength: 2},
		{name: "unknown length", contentLength: -1},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var opened, closed atomic.Int32

			next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				opened.Add(1)

				body := &recordingBody{Reader: strings.NewReader("ok")}

				return bodyResponse(req, tc.contentLength, closeCounter{body, &closed}), nil
			})
			c := newCoalescer(next, 1<<20)

			for i := range 300 {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(i%50)*time.Microsecond)

				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://x.test/race", nil)
				if resp, err := c.RoundTrip(req); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}

				cancel()
			}

			eventually(t, func() bool { return closed.Load() == opened.Load() },
				fmt.Sprintf("%d bodies opened, only %d closed", opened.Load(), closed.Load()))
			c.mu.Lock()
			defer c.mu.Unlock()

			require.Empty(t, c.calls, "calls still mapped")
		})
	}
}

func TestCoalescerIdleReaderEvicted(t *testing.T) {
	const limit = 1024

	release := make(chan struct{})
	want := bytes.Repeat([]byte("q"), 4*limit)
	next, _ := gatedNext(release, func(_ int32, req *http.Request) (*http.Response, error) {
		resp := bodyResponse(req, -1, io.NopCloser(bytes.NewReader(want)))
		resp.Uncompressed = true

		return resp, nil
	})
	c := newCoalescer(next, limit)
	c.idle = 50 * time.Millisecond
	a, b := joinTwo(t, c, context.Background(), release)
	done := make(chan error, 1)

	go func() {
		got, err := io.ReadAll(a.Body)
		if err == nil && !bytes.Equal(got, want) {
			err = fmt.Errorf("read %d bytes, want %d", len(got), len(want))
		}

		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err, "leading reader")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "the leading reader waits forever for a reader that never reads")
	}

	_, err := b.Body.Read(make([]byte, 10))
	require.ErrorIs(t, err, errCoalescedLag, "idle reader's Read")
}

func TestCoalescingSequentialReadsFinish(t *testing.T) {
	const limit = 4096

	want := bytes.Repeat([]byte("s"), 4*pumpChunk)
	url, hits, arrived, release, _ := gzipServer(t, want, false)
	hc := &http.Client{Transport: NewCacheTransport(nil, NewMemoryCache(10), WithCoalescing(), WithMaxBodySize(limit))}
	resps := coalescedPair(t, hc, url, arrived, release)
	require.Equal(t, int32(1), hits.Load(), "network requests")

	type got struct {
		body []byte
		err  error
	}

	done := make(chan [2]got, 1)

	go func() {
		var out [2]got
		for i, resp := range resps {
			out[i].body, out[i].err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}

		done <- out
	}()

	select {
	case out := <-done:
		require.NoError(t, out[0].err, "first body")
		require.Equal(t, want, out[0].body, "first body")
		require.ErrorIs(t, out[1].err, errCoalescedLag, "second body")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "reading one coalesced body, then the other, in one goroutine never finishes")
	}
}

func TestCoalescerChargesReports(t *testing.T) {
	testCases := []struct {
		name            string
		streamBody      bool
		expectedCalls   int32
		expectedCharged int
	}{
		{name: "shared body", streamBody: false, expectedCalls: 1, expectedCharged: 1},
		{name: "stream body", streamBody: true, expectedCalls: 3, expectedCharged: 3},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32

			release := make(chan struct{})
			next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					<-release
				}

				if tc.streamBody {
					return bodyResponse(req, -1, io.NopCloser(strings.NewReader("ok"))), nil
				}

				return textResponse(req, "ok"), nil
			})
			c := newCoalescer(next, 1<<20)
			reports := make([]*attemptReport, 3)

			var wg sync.WaitGroup

			for i := range reports {
				reports[i] = &attemptReport{}
				reports[i].sent()
				ctx := withAttemptReport(context.Background(), reports[i])
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://x.test/c", nil)

				wg.Add(1)
				go func() {
					defer wg.Done()

					resp, err := c.RoundTrip(req)
					if !assert.NoErrorf(t, err, "caller %d", i) {
						return
					}

					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}()

				waitParticipants(t, c, i+1)
			}

			close(release)
			wg.Wait()

			charged := 0

			for _, r := range reports {
				if r.reachedNetwork(nil) {
					charged++
				}
			}

			assert.Equal(t, tc.expectedCalls, calls.Load(), "requests sent")
			assert.Equal(t, tc.expectedCharged, charged, "callers charged (one per request sent)")
			assert.True(t, reports[0].reachedNetwork(nil), "the leader was not charged")
		})
	}
}

type closeCounter struct {
	io.ReadCloser
	n *atomic.Int32
}

func (b closeCounter) Close() error {
	b.n.Add(1)
	return b.ReadCloser.Close()
}

type recordingBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *recordingBody) Close() error {
	b.closed.Store(true)

	if c, ok := b.Reader.(io.Closer); ok {
		c.Close()
	}

	return nil
}

type trailerBody struct {
	r    io.Reader
	resp *http.Response
}

func (b *trailerBody) Close() error { return nil }

func (b *trailerBody) Read(p []byte) (int, error) {
	time.Sleep(time.Millisecond)

	n, err := b.r.Read(p)
	if err == io.EOF {
		b.resp.Trailer = http.Header{"X-Checksum": {"abc"}}
	}

	return n, err
}

func bodyResponse(req *http.Request, length int64, body io.ReadCloser) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: make(http.Header), ContentLength: length, Body: body, Request: req,
	}
}

func coalescedPair(t *testing.T, hc *http.Client, url string, arrived, release chan struct{}) [2]*http.Response {
	t.Helper()

	type got struct {
		resp *http.Response
		err  error
	}

	results := make(chan got, 2)

	get := func() {
		resp, err := hc.Get(url)
		results <- got{resp, err}
	}
	go get()

	<-arrived

	go get()

	time.Sleep(100 * time.Millisecond)
	close(release)

	var out [2]*http.Response
	for i := range out {
		select {
		case g := <-results:
			require.NoErrorf(t, g.err, "caller %d", i)
			out[i] = g.resp

			t.Cleanup(func() { g.resp.Body.Close() })
		case <-time.After(2 * time.Second):
			require.FailNow(t, "no response headers within 2s")
		}
	}

	return out
}

func concurrentGets(t *testing.T, hc *http.Client, url string, n int) []string {
	t.Helper()

	bodies := make([]string, n)

	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()

			resp, err := hc.Get(url)
			if err != nil {
				bodies[i] = "error: " + err.Error()
				return
			}

			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			bodies[i] = string(b)
		}()
	}

	t.Cleanup(wg.Wait)

	return bodies
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()

	for deadline := time.Now().Add(time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			require.FailNow(t, msg)
		}
	}
}

func gatedNext(release chan struct{}, respond func(n int32, req *http.Request) (*http.Response, error)) (http.RoundTripper, *atomic.Int32) {
	calls := new(atomic.Int32)

	return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := calls.Add(1)

		select {
		case <-release:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}

		return respond(n, req)
	}), calls
}

//nolint:unparam // The body is a parameter so call sites state what they expect back.
func gatedServer(t *testing.T, body string) (url string, hits *atomic.Int32, arrived chan struct{}, release chan struct{}) {
	t.Helper()

	hits = new(atomic.Int32)
	arrived = make(chan struct{}, 100)
	release = make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		arrived <- struct{}{}

		select {
		case <-release:
		case <-r.Context().Done():
			return
		}

		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)

	return srv.URL, hits, arrived, release
}

func gzipServer(t *testing.T, body []byte, hold bool) (url string, hits *atomic.Int32, arrived, release, cancelled chan struct{}) {
	t.Helper()

	hits = new(atomic.Int32)
	arrived, release, cancelled = make(chan struct{}, 10), make(chan struct{}), make(chan struct{})

	var once sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		arrived <- struct{}{}

		<-release
		w.Header().Set("Content-Encoding", "gzip")
		zw := gzip.NewWriter(w)
		_, _ = zw.Write(body)

		if !hold {
			zw.Close()
			return
		}

		zw.Flush()
		w.(http.Flusher).Flush()

		select {
		case <-r.Context().Done():
			once.Do(func() { close(cancelled) })
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	return srv.URL, hits, arrived, release, cancelled
}

func joinTwo(t *testing.T, c *coalescer, ctxA context.Context, release chan struct{}) (a, b *http.Response) {
	t.Helper()

	type got struct {
		resp *http.Response
		err  error
	}

	ra, rb := make(chan got, 1), make(chan got, 1)

	send := func(ctx context.Context, out chan got) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://x.test/shared", nil)

		resp, err := c.RoundTrip(req)
		out <- got{resp, err}
	}
	go send(ctxA, ra)

	waitParticipants(t, c, 1)

	go send(context.Background(), rb)

	waitParticipants(t, c, 2)
	close(release)

	var res [2]got

	for i, ch := range []chan got{ra, rb} {
		select {
		case res[i] = <-ch:
		case <-time.After(2 * time.Second):
			require.FailNow(t, "no response headers within 2s")
		}

		require.NoErrorf(t, res[i].err, "caller %d: RoundTrip", i)
		resp := res[i].resp

		t.Cleanup(func() { resp.Body.Close() })
	}

	return res[0].resp, res[1].resp
}

func stallingServer(t *testing.T, serve func(http.ResponseWriter)) (url string, cancelled chan struct{}) {
	t.Helper()

	cancelled = make(chan struct{})

	var once sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serve(w)
		w.(http.Flusher).Flush()

		select {
		case <-r.Context().Done():
			once.Do(func() { close(cancelled) })
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	return srv.URL, cancelled
}

func textResponse(req *http.Request, body string) *http.Response {
	return bodyResponse(req, int64(len(body)), io.NopCloser(strings.NewReader(body)))
}

func trickleServer(t *testing.T, size int, release chan struct{}) (url string, hits *atomic.Int32, arrived chan struct{}) {
	t.Helper()

	hits = new(atomic.Int32)
	arrived = make(chan struct{}, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		arrived <- struct{}{}

		if release != nil {
			<-release
		}

		w.Header().Set("ETag", `"big"`)
		w.Header().Set("Content-Length", strconv.Itoa(size))

		chunk := make([]byte, 1024)
		for range size / 1024 {
			if _, err := w.Write(chunk); err != nil {
				return
			}

			w.(http.Flusher).Flush()
			time.Sleep(30 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)

	return srv.URL, hits, arrived
}

func waitParticipants(t *testing.T, c *coalescer, n int) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for {
		c.mu.Lock()

		got := 0
		for _, call := range c.calls {
			got += len(call.parts)
		}
		c.mu.Unlock()

		if got == n {
			return
		}

		if time.Now().After(deadline) {
			require.FailNowf(t, "not every caller joined", "%d callers joined, want %d", got, n)
		}

		time.Sleep(time.Millisecond)
	}
}
