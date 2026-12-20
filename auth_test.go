package resilient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBearerAuthGet(t *testing.T) {
	testCases := []struct {
		name           string
		validToken     string
		tokens         []string
		expectedStatus int
		expectedAuths  []string
	}{
		{
			name:           "sends token",
			validToken:     "t1",
			tokens:         []string{"t1"},
			expectedStatus: http.StatusOK,
			expectedAuths:  []string{"Bearer t1"},
		},
		{
			name:           "gives up when token unchanged",
			validToken:     "never",
			tokens:         []string{"same"},
			expectedStatus: http.StatusUnauthorized,
			expectedAuths:  []string{"Bearer same"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, seen := authServer(t, tc.validToken)
			resp, err := fastClient(WithMiddleware(BearerAuth(&scriptedSource{tokens: tc.tokens}))).Get(srv.URL)
			require.NoError(t, err)
			readAndClose(t, resp)

			auths, _ := seen()

			require.Equal(t, tc.expectedStatus, resp.StatusCode)
			require.Equal(t, tc.expectedAuths, auths)
		})
	}
}

func TestBearerAuthRefreshesOn401(t *testing.T) {
	srv, seen := authServer(t, "new")
	src := &scriptedSource{tokens: []string{"old", "new"}}
	resp, err := fastClient(WithMiddleware(BearerAuth(src))).Post(srv.URL, "text/plain", strings.NewReader("payload"))
	require.NoError(t, err)
	readAndClose(t, resp)

	auths, bodies := seen()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, []string{"Bearer old", "Bearer new"}, auths, "want a refresh")
	require.Equal(t, []string{"payload", "payload"}, bodies, "want the body re-sent")
	assert.Equal(t, []string{"", "old"}, src.calls, "Token calls")
}

func TestBearerAuthTokenError(t *testing.T) {
	srv, seen := authServer(t, "x")
	boom := errors.New("idp down")
	_, err := fastClient(WithRetryMax(0), WithMiddleware(BearerAuth(&scriptedSource{err: boom}))).Get(srv.URL)
	require.ErrorIs(t, err, boom)
	require.ErrorContains(t, err, "getting token")

	auths, _ := seen()
	require.Empty(t, auths, "sent requests without a token")
}

func TestBearerAuthCannotResendBody(t *testing.T) {
	srv, seen := authServer(t, "new")
	src := &scriptedSource{tokens: []string{"old", "new"}}
	rt := BearerAuth(src)(http.DefaultTransport)
	req, _ := http.NewRequest(http.MethodPost, srv.URL, io.MultiReader(strings.NewReader("once")))
	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	resp.Body.Close()

	auths, _ := seen()

	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Len(t, auths, 1, "a body without GetBody can't be re-sent")
	require.Equal(t, []string{"", "old"}, src.calls, "token calls: the rejected token is still reported")
}

func TestCachedTokenSourceCaches(t *testing.T) {
	s, _, fetches, _ := newTestTokenSource("a", "b")
	for range 3 {
		tok, err := s.Token(context.Background(), "")
		require.NoError(t, err)
		require.Equal(t, "a", tok)
	}

	require.Equal(t, int32(1), fetches.Load())
}

func TestCachedTokenSourceRefreshesNearExpiry(t *testing.T) {
	s, clk, fetches, _ := newTestTokenSource("a", "b")
	_, _ = s.Token(context.Background(), "")

	clk.advance(49 * time.Second)

	tok, _ := s.Token(context.Background(), "")
	require.Equal(t, "a", tok, "refreshed with 11s left")
	clk.advance(2 * time.Second)

	tok, _ = s.Token(context.Background(), "")
	require.Equal(t, "b", tok, "want a refresh inside the leeway")
	require.Equal(t, int32(2), fetches.Load())
}

func TestCachedTokenSourceZeroExpiry(t *testing.T) {
	s, clk, fetches, ttl := newTestTokenSource("a", "b")
	*ttl = 0

	_, _ = s.Token(context.Background(), "")

	clk.advance(1000 * time.Hour)

	tok, _ := s.Token(context.Background(), "")
	require.Equal(t, "a", tok, "zero expiry refreshed")
	require.Equal(t, int32(1), fetches.Load(), "zero expiry refreshed")
}

func TestCachedTokenSourceRejection(t *testing.T) {
	s, _, fetches, _ := newTestTokenSource("a", "b")
	_, _ = s.Token(context.Background(), "")
	tok, _ := s.Token(context.Background(), "a")
	require.Equal(t, "b", tok, "rejecting the current token")
	require.Equal(t, int32(2), fetches.Load(), "rejecting the current token")

	tok, _ = s.Token(context.Background(), "a")
	require.Equal(t, "b", tok, "rejecting a stale token")
	require.Equal(t, int32(2), fetches.Load(), "rejecting a stale token refetched")
}

func TestCachedTokenSourceErrorsNotCached(t *testing.T) {
	var calls atomic.Int32

	s := NewCachedTokenSource(func(context.Context) (string, time.Time, error) {
		if calls.Add(1) == 1 {
			return "", time.Time{}, errors.New("flaky")
		}

		return "ok", time.Time{}, nil
	})
	_, err := s.Token(context.Background(), "")
	require.Error(t, err, "want the fetch error")
	tok, err := s.Token(context.Background(), "")
	require.NoError(t, err, "errors must not be cached")
	require.Equal(t, "ok", tok)
}

func TestCachedTokenSourceSharesRefresh(t *testing.T) {
	var fetches atomic.Int32

	s := NewCachedTokenSource(func(context.Context) (string, time.Time, error) {
		fetches.Add(1)
		time.Sleep(20 * time.Millisecond)

		return "tok", time.Time{}, nil
	})

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			tok, err := s.Token(context.Background(), "")
			assert.NoError(t, err)
			assert.Equal(t, "tok", tok)
		}()
	}

	wg.Wait()
	require.Equal(t, int32(1), fetches.Load(), "fetches for 10 concurrent callers")
}

func TestCachedTokenSourceWaitersCanCancel(t *testing.T) {
	release := make(chan struct{})

	var fetches atomic.Int32

	s := NewCachedTokenSource(func(context.Context) (string, time.Time, error) {
		fetches.Add(1)
		<-release

		return "tok", time.Time{}, nil
	})
	first := make(chan string)

	go func() {
		tok, _ := s.Token(context.Background(), "")
		first <- tok
	}()

	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := s.Token(ctx, "")
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.DeadlineExceeded, "want the waiter's own deadline to end the wait")
	require.LessOrEqual(t, elapsed, 500*time.Millisecond, "want the waiter's own deadline to end the wait")

	close(release)
	require.Equal(t, "tok", <-first, "first caller")
	require.Equal(t, int32(1), fetches.Load())
}

func TestCachedTokenSourceCancelledCallerDoesNotFailSharedFetch(t *testing.T) {
	release := make(chan struct{})

	var fetches atomic.Int32

	s := NewCachedTokenSource(func(ctx context.Context) (string, time.Time, error) {
		fetches.Add(1)
		<-release

		if err := ctx.Err(); err != nil {
			return "", time.Time{}, err
		}

		return "tok", time.Time{}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)

	go func() {
		_, err := s.Token(ctx, "")
		done <- err
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled, "cancelled starter")
	close(release)

	tok, err := s.Token(context.Background(), "")
	require.NoError(t, err, "the shared fetch must survive its starter's cancellation")
	require.Equal(t, "tok", tok)
	require.Equal(t, int32(1), fetches.Load())
}

func TestTokenErrorsDoNotTripBreaker(t *testing.T) {
	srv, _ := authServer(t, "tok")

	c := fastClient(WithRetryMax(0),
		WithMiddleware(BearerAuth(&flakySource{failures: 100})),
		WithCircuitBreaker(NewCircuitBreaker(WithFailureThreshold(1))))
	for range 2 {
		_, err := c.Get(srv.URL)
		require.ErrorIs(t, err, ErrRequestNotSent)
		require.NotErrorIs(t, err, ErrCircuitOpen, "token errors must not open the API host's circuit")
	}
}

func TestTokenErrorIsRetriedForPost(t *testing.T) {
	srv, seen := authServer(t, "tok")
	src := &flakySource{failures: 1}
	resp, err := fastClient(WithMiddleware(BearerAuth(src))).Post(srv.URL, "text/plain", strings.NewReader("x"))
	require.NoError(t, err, "nothing was sent, so the POST is safe to retry")
	readAndClose(t, resp)

	auths, _ := seen()
	require.Len(t, auths, 1)
	require.Equal(t, int32(2), src.calls.Load(), "token calls")
}

func TestBearerAuthDrainBounded(t *testing.T) {
	for _, timeout := range []time.Duration{0, 3 * errorBodyReadTimeout} {
		t.Run(fmt.Sprintf("Timeout=%v", timeout), func(t *testing.T) {
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(HeaderAuthorization) == "Bearer new" {
					_, _ = io.WriteString(w, "ok")
					return
				}

				w.Header().Set(HeaderContentLength, "100")
				w.WriteHeader(http.StatusUnauthorized)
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

			src := &scriptedSource{tokens: []string{"old", "new"}}
			c := fastClient(WithRetryMax(0), WithTimeout(timeout), WithAttemptTimeout(0), WithMiddleware(BearerAuth(src)))
			start := time.Now()
			done := make(chan *http.Response, 1)

			go func() {
				resp, err := c.Get(srv.URL)
				assert.NoError(t, err)

				done <- resp
			}()

			select {
			case resp := <-done:
				require.NotNil(t, resp)
				readAndClose(t, resp)
				assert.Equal(t, http.StatusOK, resp.StatusCode)
			case <-time.After(errorBodyReadTimeout + 2*time.Second):
				require.FailNow(t, "BearerAuth is still draining the stalled 401")
			}

			assert.Less(t, time.Since(start), errorBodyReadTimeout+timingSlack)
		})
	}
}

var _ TokenSource = (*CachedTokenSource)(nil)

type flakySource struct {
	calls    atomic.Int32
	failures int32
}

func (s *flakySource) Token(context.Context, string) (string, error) {
	if s.calls.Add(1) <= s.failures {
		return "", errors.New("idp down")
	}

	return "tok", nil
}

type scriptedSource struct {
	mu     sync.Mutex
	tokens []string
	i      int
	calls  []string
	err    error
}

func (s *scriptedSource) Token(_ context.Context, rejected string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, rejected)
	if s.err != nil {
		return "", s.err
	}

	if rejected != "" && s.i < len(s.tokens)-1 {
		s.i++
	}

	return s.tokens[s.i], nil
}

func (s *scriptedSource) callsSoFar() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.calls)
}

func authServer(t *testing.T, valid string) (*httptest.Server, func() (auths, bodies []string)) {
	t.Helper()

	var (
		mu            sync.Mutex
		auths, bodies []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)

		mu.Lock()

		auths = append(auths, r.Header.Get("Authorization"))
		bodies = append(bodies, string(b))
		mu.Unlock()

		if r.Header.Get("Authorization") != "Bearer "+valid {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	t.Cleanup(srv.Close)

	return srv, func() ([]string, []string) {
		mu.Lock()
		defer mu.Unlock()

		return slices.Clone(auths), slices.Clone(bodies)
	}
}

func newTestTokenSource(tokens ...string) (*CachedTokenSource, *fakeClock, *atomic.Int32, *time.Duration) {
	clk := newFakeClock()

	var fetches atomic.Int32

	ttl := new(time.Duration)
	*ttl = time.Minute
	s := NewCachedTokenSource(func(context.Context) (string, time.Time, error) {
		n := fetches.Add(1)

		exp := time.Time{}
		if *ttl > 0 {
			exp = clk.now().Add(*ttl)
		}

		return tokens[min(int(n)-1, len(tokens)-1)], exp, nil
	})
	s.now = clk.now

	return s, clk, &fetches, ttl
}
