package resilient

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// BearerAuth returns middleware that sends "Authorization: Bearer <token>" from src. On a 401 it asks src for a fresh
// token and, if it gets a different one and the request body can be re-sent, sends the request once more; a request
// that can't be re-sent gets the 401, but src is still told its token was rejected, so later requests get the fresh
// token. A token error
// fails the attempt with an error wrapping ErrRequestNotSent: it is retried per CheckRetry whatever the method, and the
// circuit breaker ignores it. The 401 is drained before the request is sent again, for at most 2s, or until the
// request's deadline if that is sooner, and then closed, so the bodies beneath it must allow Close during Read, as
// net/http's do.
func BearerAuth(src TokenSource) Middleware {
	return func(next http.RoundTripper) http.RoundTripper {
		return RoundTripFunc(func(req *http.Request) (*http.Response, error) {
			ctx := req.Context()

			tok, err := src.Token(ctx, "")
			if err != nil {
				if req.Body != nil {
					req.Body.Close()
				}

				return nil, fmt.Errorf("%w: getting token: %w", ErrRequestNotSent, err)
			}

			resp, err := next.RoundTrip(withBearer(req, tok))
			if err != nil || resp.StatusCode != http.StatusUnauthorized {
				return resp, err
			}

			again, ok := resendable(req)
			if !ok {
				// The 401 is returned, but src still learns its token was rejected, so the next request gets a fresh
				// one rather than the same dead token.
				_, _ = src.Token(ctx, tok)

				return resp, nil
			}

			fresh, err := src.Token(ctx, tok)
			if err != nil || fresh == "" || fresh == tok {
				// again is not sent, so close the body GetBody opened for it.
				if again.Body != nil {
					again.Body.Close()
				}

				return resp, nil
			}

			drainBodyBounded(ctx, resp.Body)

			return next.RoundTrip(withBearer(again, fresh))
		})
	}
}

func withBearer(req *http.Request, tok string) *http.Request {
	r := req.Clone(req.Context())
	r.Header.Set(HeaderAuthorization, "Bearer "+tok)

	return r
}

func resendable(req *http.Request) (*http.Request, bool) {
	r := req.Clone(req.Context())
	if req.Body == nil || req.Body == http.NoBody {
		return r, true
	}

	if req.GetBody == nil {
		return nil, false
	}

	body, err := req.GetBody()
	if err != nil {
		return nil, false
	}

	r.Body = body

	return r, true
}

// CachedTokenSource caches a token from fetch until it is within 10s of its expiry (a zero expiry never expires) or the
// server rejects it. Concurrent callers share one fetch, and each stops waiting when its own context ends. The shared
// fetch runs with the first caller's context values but not its cancellation, so give fetch its own timeout. Fetch
// errors are returned and not cached. A panic in fetch panics again in every caller waiting for it, and the next call
// fetches again.
//
// A CachedTokenSource needs a fetch func, so make one with NewCachedTokenSource: Token on a zero value, or on one made
// with a nil fetch, returns ErrNoTokenFetch.
type CachedTokenSource struct {
	mu       sync.Mutex
	fetch    func(ctx context.Context) (string, time.Time, error)
	token    string
	expiry   time.Time
	inflight *tokenFetch
	now      func() time.Time
}

// NewCachedTokenSource returns a CachedTokenSource around fetch, which returns a token and its expiry (e.g. an OAuth2
// client-credentials call).
func NewCachedTokenSource(fetch func(ctx context.Context) (token string, expiry time.Time, err error)) *CachedTokenSource {
	return &CachedTokenSource{fetch: fetch, now: time.Now}
}

// Token implements [TokenSource]: it returns the cached token, fetching a new one when there is none, it is about
// to expire, or it is the rejected token. Concurrent callers share one fetch.
func (s *CachedTokenSource) Token(ctx context.Context, rejected string) (string, error) {
	if s.fetch == nil {
		return "", ErrNoTokenFetch
	}

	s.mu.Lock()

	fresh := s.expiry.IsZero() || s.timeNow().Before(s.expiry.Add(-tokenExpiryLeeway))
	if s.token != "" && s.token != rejected && fresh {
		tok := s.token
		s.mu.Unlock()

		return tok, nil
	}

	f := s.inflight
	if f == nil {
		f = &tokenFetch{done: make(chan struct{})}

		s.inflight = f
		go s.run(context.WithoutCancel(ctx), f)
	}
	s.mu.Unlock()

	select {
	case <-f.done:
		if f.panicked != nil {
			panic(f.panicked)
		}

		return f.token, f.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (s *CachedTokenSource) timeNow() time.Time {
	if s.now == nil {
		return time.Now()
	}

	return s.now()
}

func (s *CachedTokenSource) run(ctx context.Context, f *tokenFetch) {
	// No caller can recover a panic in this goroutine: hand it to every caller waiting for the fetch instead, and leave
	// no fetch in flight, so that the next call fetches again.
	defer func() {
		if v := recover(); v != nil {
			s.mu.Lock()
			s.inflight = nil
			s.mu.Unlock()

			f.panicked = recovered(v, "token fetch")
			close(f.done)
		}
	}()

	tok, exp, err := s.fetch(ctx)
	s.mu.Lock()
	if err == nil {
		s.token, s.expiry = tok, exp
	}

	s.inflight = nil
	s.mu.Unlock()

	f.token, f.err = tok, err
	close(f.done)
}
