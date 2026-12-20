package resilient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type coalescer struct {
	next http.RoundTripper
	// most body bytes held for the readers of a shared body.
	limit int64

	// how long a reader holding the buffer may go without reading while another waits.
	idle time.Duration

	// keyFunc is the cache's key func; nil means DefaultCacheKey (see identityChanged).
	keyFunc func(*http.Request) string

	mu sync.Mutex
	// calls still waiting for headers.
	calls map[string]*sharedCall
}

type participant struct {
	c    *coalescer
	call *sharedCall
	// the caller's own request.
	req *http.Request

	// done when the caller gives up.
	ctx context.Context

	stop context.CancelFunc
	// its reader of a shared body; set, under the coalescer's mutex, when headers arrive.
	body *sharedBody

	// leader is true for the caller whose request started the call. Every other participant joined it and, for the rate
	// limiter, caused no request of its own (see attemptReport.joined) unless the body turns out to be unshareable (see
	// result).
	leader bool

	once sync.Once
}

func participantContext(req *http.Request) (ctx context.Context, stop context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(req.Context())
	//nolint:staticcheck // Request.Cancel is deprecated but still honoured by net/http, so callers that set it are supported.
	if req.Cancel != nil {
		go func() {
			select {
			case <-req.Cancel:
				cancel(errRequestCanceled)
			case <-ctx.Done():
			}
		}()
	}

	return ctx, func() { cancel(nil) }
}

func (p *participant) leave() {
	p.once.Do(func() {
		p.stop()
		p.c.leave(p)
	})
}

func (p *participant) err() error {
	if err := p.req.Context().Err(); err != nil {
		return err
	}

	return errRequestCanceled
}

func newCoalescer(next http.RoundTripper, limit int64) *coalescer {
	return &coalescer{next: next, limit: limit, idle: coalesceIdle, calls: make(map[string]*sharedCall)}
}

// coalesceKey returns the key of the requests req may share a response with: same method, URL, Host and headers, and,
// when the cache transport above set them, the same invalidation epoch and generation of the URL (see
// withCoalesceGeneration).
func coalesceKey(req *http.Request) string {
	var b strings.Builder
	b.WriteString(req.Method + " " + req.URL.String() + " " + req.Host)

	for _, k := range slices.Sorted(maps.Keys(req.Header)) {
		b.WriteString("\n" + k + ":" + strings.Join(req.Header[k], "\x00"))
	}

	if g, ok := req.Context().Value(coalesceGenerationKey{}).(coalesceGeneration); ok {
		// No header name has a space.
		b.WriteString("\n epoch " + strconv.FormatUint(g.epoch, 10) + " generation " + g.value)
	}

	return b.String()
}

type coalesceGenerationKey struct{}

type coalesceGeneration struct {
	epoch uint64
	value string

	// requestTime is when the request entered its cache transport, which records it as the stored response's
	// RequestTime. It isn't part of the key: callers that join a request share the leader's (see sharedBody.requestTime).
	requestTime time.Time
}

// withCoalesceGeneration records the invalidation epoch of a request's URL in its cache transport (see
// cacheTransport.invalidateURL), as it was before the request was looked up, and the Generation of the URL's record
// that its response would be stored under, so that a request looked up after an invalidation, by this process (a new
// epoch) or by another sharing the backend (a new record), never shares the response to one sent before it, which may
// predate the change. requestTime is the time the request entered the cache transport.
func withCoalesceGeneration(ctx context.Context, epoch uint64, value string, requestTime time.Time) context.Context {
	return context.WithValue(ctx, coalesceGenerationKey{}, coalesceGeneration{epoch: epoch, value: value, requestTime: requestTime})
}

func (c *coalescer) RoundTrip(req *http.Request) (*http.Response, error) {
	// A protocol switch (Upgrade) belongs to one connection and can't be shared.
	if req.Method != http.MethodGet || (req.Body != nil && req.Body != http.NoBody) || req.Header.Get(HeaderUpgrade) != "" {
		return c.next.RoundTrip(req)
	}

	p := c.join(coalesceKey(req), req)
	select {
	case <-p.call.headers:
		return c.result(p)
	case <-p.ctx.Done():
		p.leave()
		return nil, p.err()
	}
}

func (c *coalescer) join(key string, req *http.Request) *participant {
	ctx, stop := participantContext(req)

	c.mu.Lock()
	call := c.calls[key]

	leader := call == nil
	if leader {
		// The shared request keeps the first caller's values but not its cancellation: it is cancelled once every
		// participant has left.
		sctx, cancel := context.WithCancel(context.WithoutCancel(req.Context()))
		sent := req.Clone(sctx)
		//nolint:staticcheck // See above: the shared request must not carry one caller's Cancel channel.
		sent.Cancel = nil // a caller's Cancel channel ends only its own part.
		call = &sharedCall{key: key, ctx: sctx, cancel: cancel, req: sent, headers: make(chan struct{}), parts: make(map[*participant]struct{})}

		c.calls[key] = call
		go c.run(call)
	}

	p := &participant{c: c, call: call, req: req, ctx: ctx, stop: stop, leader: leader}
	call.parts[p] = struct{}{}
	c.mu.Unlock()

	if !leader {
		attemptReportFrom(req.Context()).joined()
	}

	context.AfterFunc(ctx, p.leave)

	return p
}

func (c *coalescer) leave(p *participant) {
	call := p.call

	c.mu.Lock()
	delete(call.parts, p)
	body := p.body
	orphan := c.endIfDoneLocked(call)
	c.mu.Unlock()

	if body != nil {
		body.pump.drop(body)
	}

	if orphan != nil {
		orphan.Close()
	}
}

// endIfDoneLocked cancels call once no participant takes part in it and no body closed unread is being drained,
// returning a body nobody took, for the caller to close once it has released c.mu.
func (c *coalescer) endIfDoneLocked(call *sharedCall) (orphan io.Closer) {
	if len(call.parts) > 0 || call.draining > 0 {
		return nil
	}

	if c.calls[call.key] == call {
		delete(c.calls, call.key)
	}

	if call.resp != nil && call.pump == nil && !call.owned {
		call.owned = true
		orphan = call.resp.Body
	}

	call.cancel()

	return orphan
}

// drain lets the pump read a shared body that a caller closed unread to its end, as net/http drains a body closed
// early: one of known length up to maxPostCloseReadBytes, or of unknown length, for up to maxPostCloseReadTime. Till
// then it keeps call alive, even once every participant has left, so that the transport can reuse the connection.
func (c *coalescer) drain(call *sharedCall, s *pump) {
	if call.head.ContentLength > maxPostCloseReadBytes || s.finished() {
		return
	}

	c.mu.Lock()
	call.draining++
	c.mu.Unlock()
	s.wanted()

	go func() {
		t := time.NewTimer(maxPostCloseReadTime)
		select {
		case <-s.done:
		case <-t.C:
		}

		t.Stop()
		c.mu.Lock()
		call.draining--
		orphan := c.endIfDoneLocked(call)
		c.mu.Unlock()

		if orphan != nil {
			orphan.Close()
		}
	}()
}

// panicError carries a panic from a goroutine of this package (the shared request's, a lookup's or a token fetch's) to
// every caller waiting for it, which panics again with it, as golang.org/x/sync/singleflight does: unrecovered there,
// it would kill the process.
type panicError struct {
	value any
	stack []byte

	// where names the goroutine, for Error; "" is a coalesced request's.
	where string
}

// recovered returns a panicError for v, a value recovered in the goroutine named by where, with its stack.
func recovered(v any, where string) *panicError {
	return &panicError{value: v, stack: debug.Stack(), where: where}
}

func (p *panicError) Error() string {
	where := p.where
	if where == "" {
		where = "coalesced request"
	}

	return fmt.Sprintf("client: panic in %s: %v\n\n%s", where, p.value, p.stack)
}

func (p *panicError) Unwrap() error {
	err, _ := p.value.(error)
	return err
}

func (c *coalescer) send(req *http.Request) (resp *http.Response, err error) {
	defer func() {
		if v := recover(); v != nil {
			resp, err = nil, recovered(v, "")
		}
	}()

	return c.next.RoundTrip(req)
}

//nolint:gocyclo
func (c *coalescer) run(call *sharedCall) {
	// send turns a panic into an error, but runtime.Goexit in the transport beneath can't be recovered: it ends this
	// goroutine after running its deferred calls, so fail the call here, or its callers would wait for it forever and
	// every later caller would join it (the normalReturn pattern of golang.org/x/sync/singleflight).
	normalReturn := false
	defer func() {
		if normalReturn {
			return
		}

		c.mu.Lock()
		if c.calls[call.key] == call {
			delete(c.calls, call.key)
		}

		call.err = errCoalescedGoexit
		close(call.headers)
		c.mu.Unlock()
		call.cancel()
	}()

	resp, err := c.send(call.req)
	normalReturn = true

	var s *pump

	perCaller := err == nil && c.identityChanged(call, resp)
	if err == nil && !perCaller && c.shareable(resp) {
		s = newPump(call.ctx, call.cancel, resp.Body, c.limit, c.idle)
	}

	c.mu.Lock()
	if c.calls[call.key] == call {
		delete(c.calls, call.key) // later callers send a new request.
	}

	call.resp, call.pump, call.err, call.perCaller = resp, s, err, perCaller
	if err == nil {
		call.head = *resp
		call.head.Body = nil

		call.head.Trailer = resp.Trailer.Clone() // the transport fills resp.Trailer in at EOF.
		if s != nil {
			for p := range call.parts {
				p.body = s.reader(p)
			}
		}
	}

	nobody := err == nil && len(call.parts) == 0
	if nobody {
		call.owned = true
	}

	close(call.headers)
	c.mu.Unlock()

	switch {
	case err != nil:
		call.cancel()
	case nobody: // every caller left before headers; leave cancelled the call.
		resp.Body.Close()
	case s != nil:
		s.run()
	}
}

// identityChanged reports whether the transport beneath sent something other than what the callers asked for, beyond
// tracing IDs and the like, by DefaultCacheKey or by the cache's own key func: credentials it added may depend on the
// caller's context, so that answer is the leader's alone.
func (c *coalescer) identityChanged(call *sharedCall, resp *http.Response) bool {
	sent := resp.Request
	if sent == nil || sent == call.req {
		return false
	}

	return DefaultCacheKey(sent) != DefaultCacheKey(call.req) || (c.keyFunc != nil && c.keyFunc(sent) != c.keyFunc(call.req))
}

func (c *coalescer) shareable(resp *http.Response) bool {
	if resp.StatusCode == http.StatusSwitchingProtocols || strings.HasPrefix(resp.Header.Get(HeaderContentType), "text/event-stream") {
		return false
	}
	// A cookie is issued to one client: every caller needs its own.
	if len(resp.Header.Values(HeaderSetCookie)) > 0 {
		return false
	}

	return (resp.ContentLength >= 0 && resp.ContentLength <= c.limit) || resp.Uncompressed
}

func (c *coalescer) result(p *participant) (*http.Response, error) {
	call := p.call
	if p.ctx.Err() != nil { // gave up just as headers arrived.
		p.leave()
		return nil, p.err()
	}

	if call.err != nil {
		p.leave()

		if pe := (*panicError)(nil); errors.As(call.err, &pe) {
			panic(pe)
		}

		return nil, call.err
	}

	resp := c.response(call, p.req)
	if call.pump != nil {
		// p stays a participant until it closes the body or its context ends.
		p.body.resp = resp
		resp.Body = p.body

		return resp, nil
	}
	// An unshareable response costs one request per caller that gets here: one takes the shared request's body and the
	// others send their own. The leader's charge covers whichever of those it gets, so each joiner is charged again.
	// A response that may depend on the leader's context goes to the leader or to nobody.
	if !p.leader {
		attemptReportFrom(p.req.Context()).unjoined()
	}

	c.mu.Lock()

	take := !call.owned && (p.leader || !call.perCaller)
	if take {
		call.owned = true
	}
	c.mu.Unlock()

	if !take {
		// It can't be shared, and it belongs to another caller.
		p.leave()
		return c.next.RoundTrip(p.req)
	}
	// p stays a participant until it closes the body or its context ends; then the shared request is cancelled, which
	// fails a blocked Read.
	resp.Body = &ownedBody{r: call.resp.Body, rc: call.resp.Body, p: p, resp: resp}

	return resp, nil
}

func (c *coalescer) response(call *sharedCall, req *http.Request) *http.Response {
	resp := call.head
	resp.Header = call.head.Header.Clone()
	resp.Trailer = call.head.Trailer.Clone()

	resp.Request = req
	if sent := call.head.Request; sent != nil && sent != call.req {
		// The transport beneath replaced the request (for example to add credentials). Waiters share every header, so
		// it would have sent the same for this one: report that, with the waiter's context, so the cache above can see
		// it.
		r := *req
		r.URL, r.Host = sent.URL, sent.Host
		r.Header = sent.Header.Clone()
		resp.Request = &r
	}

	return &resp
}

type ownedBody struct {
	r  io.Reader
	rc io.Closer
	p  *participant
	// the participant's response, for trailers.
	resp *http.Response

	closed  atomic.Bool
	trailed bool
}

func (b *ownedBody) Read(dst []byte) (int, error) {
	n, err := b.r.Read(dst)
	if err == io.EOF && !b.trailed {
		b.trailed = true
		copyTrailer(b.resp, b.p.call.resp.Trailer)
	}

	if err != nil && err != io.EOF && !b.closed.Load() && b.p.ctx.Err() != nil {
		err = b.p.err()
	}

	return n, err
}

func (b *ownedBody) Close() error {
	b.closed.Store(true)

	if b.p.ctx.Err() != nil {
		// The caller gave up on the body (Do does, to retire a 5xx's connection): leave first, so that, if it was the
		// last participant (nobody else can read this body), the shared request is cancelled before the body is closed
		// and the transport drops the connection rather than draining it for reuse.
		b.p.leave()
	}

	err := b.rc.Close()
	b.p.leave()

	return err
}

func copyTrailer(dst *http.Response, src http.Header) {
	if len(src) == 0 {
		return
	}

	if dst.Trailer == nil {
		dst.Trailer = make(http.Header, len(src))
	}

	for k, vs := range src {
		dst.Trailer[k] = slices.Clone(vs)
	}
}

type pump struct {
	// the shared request's.
	ctx context.Context

	cancel context.CancelFunc
	src    io.ReadCloser
	limit  int64
	idle   time.Duration
	// signalled when the buffer may have shrunk.
	room chan struct{}

	// closed when a reader first reads, or a body closed unread is drained; not read before.
	read chan struct{}

	// closes read.
	once sync.Once

	// closed once the body has been read to its end or given up on.
	done chan struct{}

	mu sync.Mutex
	// body bytes from offset base on.
	buf []byte

	base int64
	// io.EOF or the read error, once src is done.
	err error

	// closed, and replaced, whenever buf or err changes.
	changed chan struct{}

	readers map[*sharedBody]struct{}
}

func newPump(ctx context.Context, cancel context.CancelFunc, src io.ReadCloser, limit int64, idle time.Duration) *pump {
	return &pump{
		ctx: ctx, cancel: cancel, src: src, limit: limit, idle: idle,
		room: make(chan struct{}, 1), read: make(chan struct{}), done: make(chan struct{}), changed: make(chan struct{}),
		readers: make(map[*sharedBody]struct{}),
	}
}

// wanted tells the pump that a reader wants the body.
func (s *pump) wanted() { s.once.Do(func() { close(s.read) }) }

// finished reports whether the pump has stopped reading the body.
func (s *pump) finished() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *pump) reader(p *participant) *sharedBody {
	b := &sharedBody{pump: s, p: p, last: time.Now()}
	s.mu.Lock()
	s.readers[b] = struct{}{}
	s.mu.Unlock()

	return b
}

func (s *pump) run() {
	// A panic reading the body is recovered, but runtime.Goexit can't be: it ends this goroutine after running its
	// deferred calls, and recover returns nil. Either way, every reader gets an error, or they would wait forever (the
	// normalReturn pattern of golang.org/x/sync/singleflight, as in coalescer.run).
	normalReturn := false
	defer func() {
		if !normalReturn {
			err := errCoalescedBodyGoexit
			if v := recover(); v != nil {
				err = recovered(v, "")
			}

			s.mu.Lock()
			s.err = err
			s.notify()
			s.mu.Unlock()
		}

		s.src.Close()
		s.cancel()
		close(s.done)
	}()

	s.fill()

	normalReturn = true
}

// fill copies the body into buf, once a reader first reads or a body closed unread is drained, until it ends, fails,
// or the shared request is cancelled. Waiting means that if every caller gives up without reading, as Do does with a
// 5xx it retries, the shared request is cancelled before the body is read, so the transport drops the connection
// instead of reusing it.
func (s *pump) fill() {
	select {
	case <-s.read:
	case <-s.ctx.Done():
	}

	chunk := make([]byte, pumpChunk)
	for s.waitRoom() {
		n, err := s.src.Read(chunk)
		s.mu.Lock()

		s.buf = append(s.buf, chunk[:n]...)
		if err != nil {
			s.err = err
		}

		s.notify()
		s.mu.Unlock()

		if err != nil {
			return
		}
	}
	// Every reader left.
	s.mu.Lock()
	s.err = s.ctx.Err()
	s.notify()
	s.mu.Unlock()
}

func (s *pump) waitRoom() bool {
	for {
		s.mu.Lock()
		full := int64(len(s.buf)) > s.limit
		s.mu.Unlock()

		if !full {
			return s.ctx.Err() == nil
		}

		select {
		case <-s.room:
		case <-s.ctx.Done():
			return false
		}
	}
}

func (s *pump) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *pump) trim() {
	low := s.base + int64(len(s.buf))
	for b := range s.readers {
		low = min(low, b.off)
	}

	if n := low - s.base; n > 0 {
		s.buf = s.buf[n:]
		if len(s.buf) == 0 {
			s.buf = nil
		}

		s.base = low
		select {
		case s.room <- struct{}{}:
		default:
		}
	}
}

func (s *pump) evictIdle() time.Duration {
	now := time.Now()

	for int64(len(s.buf)) > s.limit {
		low := s.base + int64(len(s.buf))
		for r := range s.readers {
			low = min(low, r.off)
		}

		var (
			slow []*sharedBody
			wait time.Duration
		)

		for r := range s.readers {
			if r.off != low {
				continue
			}

			slow = append(slow, r)
			wait = max(wait, s.idle-now.Sub(r.last))
		}

		if wait > 0 {
			return wait
		}

		for _, r := range slow {
			r.evicted = true
			delete(s.readers, r)
		}

		s.trim()
	}

	return 0
}

func (s *pump) drop(b *sharedBody) {
	s.mu.Lock()
	delete(s.readers, b)
	s.trim()
	s.mu.Unlock()
}

type sharedBody struct {
	pump *pump
	p    *participant
	// the participant's response, for trailers.
	resp *http.Response

	// guarded by pump.mu.
	off int64

	// when it last read; guarded by pump.mu.
	last time.Time

	// dropped for holding a full buffer while idle; guarded by pump.mu.
	evicted bool

	closed  atomic.Bool
	trailed bool
}

//nolint:gocyclo
func (b *sharedBody) Read(dst []byte) (int, error) {
	s := b.pump
	s.wanted()

	for {
		if b.closed.Load() || b.p.ctx.Err() != nil {
			return 0, b.gone()
		}

		s.mu.Lock()
		if _, live := s.readers[b]; !live {
			evicted := b.evicted
			s.mu.Unlock()

			if evicted {
				return 0, errCoalescedLag
			}

			return 0, b.gone()
		}

		if i := b.off - s.base; i < int64(len(s.buf)) {
			n := copy(dst, s.buf[i:])
			b.off += int64(n)
			b.last = time.Now()

			s.trim()
			s.mu.Unlock()

			return n, nil
		}

		err, changed := s.err, s.changed

		var wait time.Duration
		if err == nil {
			wait = s.evictIdle()
		}
		s.mu.Unlock()

		if err != nil {
			if err == io.EOF && !b.trailed {
				b.trailed = true
				copyTrailer(b.resp, b.p.call.resp.Trailer)
			}

			return 0, err
		}

		if wait == 0 {
			select {
			case <-changed:
			case <-b.p.ctx.Done():
			}

			continue
		}

		t := time.NewTimer(wait)
		select {
		case <-changed:
		case <-b.p.ctx.Done():
		case <-t.C: // check again for idle readers.
		}

		t.Stop()
	}
}

// requestTime returns the time the shared request entered its cache transport: the leader's, which the response
// answers, rather than that of a caller that joined later. It is zero if the request didn't come from a cache transport.
func (b *sharedBody) requestTime() time.Time {
	g, _ := b.p.call.req.Context().Value(coalesceGenerationKey{}).(coalesceGeneration)
	return g.requestTime
}

// claimStore reports whether this caller is the first to store the shared response: every caller's cache transport
// would store the same response, so only the first does.
func (b *sharedBody) claimStore() bool {
	return b.p.call.stored.CompareAndSwap(false, true)
}

func (b *sharedBody) gone() error {
	if b.closed.Load() {
		return http.ErrBodyReadAfterClose
	}

	return b.p.err()
}

// Close leaves the call. Closed unread while the caller's context is live, the body is drained, as net/http drains
// one, so the connection can be reused (see coalescer.drain); once the context has ended, as when Do disposes of a
// 5xx, it isn't, so the last participant leaving cancels the shared request and the connection is dropped.
func (b *sharedBody) Close() error {
	if !b.closed.Swap(true) && b.p.ctx.Err() == nil {
		b.p.c.drain(b.p.call, b.pump)
	}

	b.p.leave()

	return nil
}
