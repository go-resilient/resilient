package resilient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
)

// Request wraps an *[http.Request] with a body that can be replayed on every retry attempt. Do sends a copy of it per
// attempt and never modifies it, so a Request can be sent again once Do returns, but it must not be used by more than
// one Do call at a time.
//
// Change the body only with SetBody: Do, BodyBytes and WriteTo fail with an error wrapping ErrBodyAssigned if the
// embedded request's Body or GetBody has been assigned directly. Two assignments that change nothing are allowed:
// setting Body to nil or [http.NoBody] when there is no body, and setting GetBody to nil. A cleared GetBody stops the
// body being sent again within an attempt, as with net/http: a 307 or 308 redirect is returned instead of followed,
// and WithTokenSource doesn't resend it after a 401. Do's retries still send the body, from its own copy.
type Request struct {
	*http.Request

	// body returns a new reader for each send, which the receiver owns and must close; nil means no body. No two
	// readers share any state.
	body func() (io.ReadCloser, error)

	// installed is the Body setBody gave the embedded request, to tell when the caller has replaced it.
	installed io.ReadCloser

	// see SetResponseHandler.
	handler ResponseHandlerFunc

	// bare marks a StandardClient redirect hop that has left the first request's domain: it gets no sensitive default
	// headers and skips Middleware (see bareRedirect).
	bare bool

	// lastResponse marks a RoundTripper request whose retries, when they end on a response, return it (see
	// Client.RoundTripperLastResponse).
	lastResponse bool
}

// NewRequest is NewRequestWithContext using [context.Background].
func NewRequest(method, url string, body any) (*Request, error) {
	return NewRequestWithContext(context.Background(), method, url, body)
}

// NewRequestWithContext creates a Request whose body can be re-sent on retries.
//
// body may be nil, []byte, string, *[bytes.Buffer], func() ([io.Reader], error), an [io.ReadSeeker], or any other [io.Reader]
// (read fully into memory once). Every reader is sent from where it is, as net/http sends it: the bytes before its
// offset are not part of the body. A ReadSeeker that is also an [io.ReaderAt] (*[bytes.Reader], *[strings.Reader], a
// regular *[os.File]) is sent from that offset on every attempt through ReadAt, so the library seeks it here, to learn
// its size, leaves it where it was, and never reads or moves it again. Any other ReadSeeker, and one that can't seek,
// such as an *[os.File] for a pipe or stdin, is read into memory once. The library never closes a
// body passed here.
//
// A func is called once per send (every attempt, and every resend of an attempt, such as BearerAuth's after a 401 or a
// 307 redirect), and must return a new reader each time. When that reader is an [io.Closer] it is closed once its send is
// done, so func() ([io.Reader], error) { return [os.Open](name) } is a replayable file body. When it has a Len() int method,
// like *[bytes.Reader], its length is sent as Content-Length; otherwise the body is sent chunked unless the Request's
// ContentLength is set. The readers must all have the same content.
func NewRequestWithContext(ctx context.Context, method, url string, body any) (*Request, error) {
	bodyFn, size, err := bodyFunc(body)
	if err != nil {
		return nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, err
	}

	return newRequest(httpReq, bodyFn, size)
}

// FromRequest wraps an existing *[http.Request]. r is cloned rather than modified, but its body is consumed and closed:
// r.GetBody is used to replay the body when set, otherwise the body is read into memory. Each reader GetBody returns is
// closed once its send is done.
func FromRequest(r *http.Request) (*Request, error) {
	var bodyFn func() (io.ReadCloser, error)

	size := r.ContentLength
	switch {
	case r.Body == nil || r.Body == http.NoBody:
		size = 0
	case r.GetBody != nil:
		bodyFn = r.GetBody

		if size == 0 {
			size = -1 // non-nil body with zero length means unknown.
		}

		r.Body.Close()
	default:
		buf, err := io.ReadAll(r.Body)
		r.Body.Close()

		if err != nil {
			return nil, fmt.Errorf("client: reading request body: %w", err)
		}

		bodyFn = bytesBody(buf)
		size = int64(len(buf))
	}

	return newRequest(r.Clone(r.Context()), bodyFn, size)
}

// SetBody replaces r's body and ContentLength. body accepts the same types as NewRequest; nil removes the body. r is
// unchanged if it returns an error.
func (r *Request) SetBody(body any) error {
	bodyFn, size, err := bodyFunc(body)
	if err != nil {
		return err
	}

	r.setBody(bodyFn, size)

	return nil
}

// BodyBytes returns a copy of r's body, for example to sign it, and nil if it has none. The body is still sent in full.
// A func body is called once more for it.
func (r *Request) BodyBytes() ([]byte, error) {
	if err := r.checkBody(); err != nil {
		return nil, err
	}

	if r.body == nil {
		return nil, nil
	}

	var buf bytes.Buffer
	if _, err := r.WriteTo(&buf); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// WriteTo writes r's body to w, like BodyBytes. It implements [io.WriterTo].
func (r *Request) WriteTo(w io.Writer) (int64, error) {
	if err := r.checkBody(); err != nil {
		return 0, err
	}

	if r.body == nil {
		return 0, nil
	}

	body, err := r.body()
	if err != nil {
		return 0, fmt.Errorf("client: opening request body: %w", err)
	}
	defer body.Close()

	return io.Copy(w, body)
}

// SetResponseHandler makes Do pass fn the response that CheckRetry accepted, so that failing to process it, such as a
// body cut off midway, can be retried like any failed attempt. When fn returns an error, CheckRetry is asked again with
// that error (DefaultRetryPolicy retries it), and a request that isn't idempotent is still not repeated unless
// Client.RetryNonIdempotent is set (Client.RetryRateLimited does not allow it), as the server has already handled it.
//
// fn sees every status that isn't retried, so it must check for errors such as a 404, and it may run more than once, so
// it must discard what an earlier run left behind. Client.MaxResponseBodySize and Client.Timeout apply to its reads,
// Client.AttemptTimeout does not. Do returns the response fn accepted; whichever of fn and the caller is last to use
// the body must close it. nil removes the handler.
func (r *Request) SetResponseHandler(fn ResponseHandlerFunc) { r.handler = fn }

// WithContext returns a shallow copy of r with its context changed to ctx.
func (r *Request) WithContext(ctx context.Context) *Request {
	return r.with(r.Request.WithContext(ctx))
}

func (r *Request) with(hr *http.Request) *Request {
	d := *r
	d.Request = hr

	return &d
}

func newRequest(httpReq *http.Request, bodyFn func() (io.ReadCloser, error), size int64) (*Request, error) {
	r := &Request{Request: httpReq}
	r.setBody(bodyFn, size)

	return r, nil
}

func (r *Request) setBody(bodyFn func() (io.ReadCloser, error), size int64) {
	if size == 0 {
		bodyFn = nil
	}

	r.body = bodyFn

	httpReq := r.Request
	if bodyFn == nil {
		httpReq.ContentLength = 0
		httpReq.GetBody = nil
	} else {
		// For client requests, ContentLength 0 with a non-nil Body means unknown.
		httpReq.ContentLength = max(size, 0)
		httpReq.GetBody = bodyFn
	}

	if bodyFn != nil {
		// Don't produce the body until something reads it. Do never sends this one (each attempt gets its own reader
		// from attempt()); it is read only when the embedded *http.Request is sent directly.
		httpReq.Body = &lazyBody{open: bodyFn}
	} else {
		httpReq.Body = nil
	}

	r.installed = httpReq.Body
}

// checkBody reports whether the caller assigned the embedded request's Body or GetBody instead of calling SetBody: Do
// sends r.body, so such a body would silently not be sent. Assignments that change nothing are allowed: nil and
// [http.NoBody] both mean no body, and a cleared GetBody only stops resends within an attempt (see attempt).
func (r *Request) checkBody() error {
	bodyKept := r.Body == r.installed ||
		r.body == nil && (r.Body == nil || r.Body == http.NoBody)
	if !bodyKept || r.GetBody != nil && !sameFunc(r.GetBody, r.body) {
		return fmt.Errorf("%w; use SetBody", ErrBodyAssigned)
	}

	return nil
}

// sameFunc reports whether a and b are both nil or the same func. Two different closures of one func literal compare
// equal, so it can miss a change, but it never reports one that wasn't made.
func sameFunc(a, b func() (io.ReadCloser, error)) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer()
}

type lazyBody struct {
	open func() (io.ReadCloser, error)
	r    io.ReadCloser
}

func (b *lazyBody) Read(p []byte) (int, error) {
	if b.r == nil {
		r, err := b.open()
		if err != nil {
			return 0, fmt.Errorf("client: opening request body: %w", err)
		}

		b.r = r
	}

	return b.r.Read(p)
}

func (b *lazyBody) Close() error {
	if b.r == nil {
		return nil
	}

	return b.r.Close()
}

func (r *Request) attempt() (*http.Request, error) {
	if err := r.checkBody(); err != nil {
		return nil, err
	}

	a := *r.Request
	a.URL = cloneURL(r.URL)
	a.Header = r.Header.Clone()

	a.Body = nil
	if a.GetBody != nil {
		// checkBody saw it is r.body's func; give the attempt r.body itself, for redirects and connection retries. A
		// caller who cleared GetBody did so to stop the body being sent again by a 307 or 308 redirect, or a resend
		// below Do (WithTokenSource after a 401), so it stays nil: Do's own retries replay r.body without it.
		a.GetBody = r.body
	}

	if r.body != nil {
		body, err := r.body()
		if err != nil {
			return nil, fmt.Errorf("client: rewinding request body: %w", err)
		}

		a.Body = body
		if sized, ok := body.(sizedBody); ok && a.ContentLength == 0 {
			if sized.size > 0 {
				a.ContentLength = sized.size
			} else {
				// For client requests, ContentLength 0 with a non-nil Body means unknown.
				body.Close()

				a.Body = http.NoBody
			}
		}
	}

	return &a, nil
}

// cloneURL returns a deep copy of u, as [http.Request.Clone] makes, so that changing an attempt's URL (or its User)
// doesn't change the Request's.
func cloneURL(u *url.URL) *url.URL {
	if u == nil {
		return nil
	}

	u2 := *u
	if u.User != nil {
		u2.User = new(*u.User)
	}

	return &u2
}

func bodyFunc(body any) (func() (io.ReadCloser, error), int64, error) {
	switch b := body.(type) {
	case nil:
		return nil, 0, nil
	case func() (io.Reader, error):
		return readerFuncBody(b), -1, nil
	case []byte:
		return bytesBody(b), int64(len(b)), nil
	case string:
		return func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(b)), nil }, int64(len(b)), nil
	case *bytes.Buffer:
		buf := b.Bytes()
		return bytesBody(buf), int64(len(buf)), nil
	case io.ReadSeeker:
		// The body is what is left from the reader's offset, as net/http sends it: the bytes before were the caller's.
		off, err := b.Seek(0, io.SeekCurrent)
		if err != nil {
			// Some ReadSeekers can't seek (e.g. an *os.File that is a pipe or stdin); treat them like any other
			// io.Reader.
			return readAllBody(b)
		}

		end, err := b.Seek(0, io.SeekEnd)
		if err != nil {
			return readAllBody(b)
		}
		// Seeking back to off leaves the caller's reader where it was, and, below, readies it to be read once.
		if _, err := b.Seek(off, io.SeekStart); err != nil {
			return nil, 0, fmt.Errorf("client: rewinding request body: %w", err)
		}

		if ra, ok := b.(io.ReaderAt); ok {
			// Each send gets its own offset over ra, so no send moves or waits for another, and the caller's reader is
			// never moved.
			size := max(end-off, 0)

			return func() (io.ReadCloser, error) {
				return io.NopCloser(io.NewSectionReader(ra, off, size)), nil
			}, size, nil
		}
		// Re-seeking one reader per send would race a transport still reading the previous send, so read it once.
		return readAllBody(b)
	case io.Reader:
		return readAllBody(b)
	default:
		// A named func type, such as a ReaderFunc type of another package, doesn't match the func case.
		if v, t := reflect.ValueOf(body), reflect.TypeFor[func() (io.Reader, error)](); v.CanConvert(t) {
			return readerFuncBody(v.Convert(t).Interface().(func() (io.Reader, error))), -1, nil
		}

		return nil, 0, fmt.Errorf("client: unsupported request body type %T", body)
	}
}

// sizedBody is a func body whose reader knew its length.
type sizedBody struct {
	io.ReadCloser
	size int64
}

func readerFuncBody(open func() (io.Reader, error)) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		rd, err := open()
		if err != nil {
			return nil, err
		}

		rc, ok := rd.(io.ReadCloser)
		if !ok {
			rc = io.NopCloser(rd)
		}

		if l, ok := rd.(interface{ Len() int }); ok {
			return sizedBody{ReadCloser: rc, size: int64(l.Len())}, nil
		}

		return rc, nil
	}
}

func readAllBody(r io.Reader) (func() (io.ReadCloser, error), int64, error) {
	buf, err := io.ReadAll(r)
	if err != nil {
		return nil, 0, fmt.Errorf("client: reading request body: %w", err)
	}

	return bytesBody(buf), int64(len(buf)), nil
}

func bytesBody(b []byte) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil }
}
